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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.lv.LiveViewAnchor;
import io.questdb.cairo.lv.LiveViewCheckpointAnchorPlan;
import io.questdb.cairo.lv.LiveViewDefinition;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionFactoryCache;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.LiveViewCompileMode;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.date.TimestampFloorFromOffsetUtcFunctionFactory;
import io.questdb.griffin.engine.functions.date.TimestampFloorFunctionFactory;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.CommonUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * The ANCHOR clause of a live view the legacy planner compiles. Its window factory carries no anchor, so the anchor
 * comes from the text {@code LiveViewDefinition.LvAnchorSpec} stores: the parser's SQL rendering of the ANCHOR
 * EXPRESSION, or the call it synthesizes from ANCHOR DAILY. The new planner binds the anchor into the plan instead; this
 * goes with the legacy planner.
 */
public final class LiveViewLegacyAnchor {
    // The UTC offset the synthesized ANCHOR DAILY call passes beside the zone name; any other value is a hand-written
    // anchor the checkpoint plan does not describe.
    private static final String UTC_ZERO_OFFSET = "+00:00";

    private LiveViewLegacyAnchor() {
    }

    /**
     * Compiles the stored anchor against the input of the window, which is what the window functions and their
     * PARTITION BY keys resolve against and the shape of the records reaching the anchor dispatch at runtime; returns
     * null for a view with no ANCHOR.
     */
    public static @Nullable LiveViewAnchor compile(
            CairoConfiguration configuration,
            FunctionFactoryCache functionFactoryCache,
            SqlCompiler compiler,
            String viewName,
            @Nullable LiveViewDefinition.LvAnchorSpec spec,
            RecordMetadata windowInputMetadata,
            ObjList<WindowFunction> windowFunctions,
            @Nullable ObjList<WindowFunction> anchorableWindowFunctions,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (spec == null || spec.anchorExpressionSql == null) {
            return null;
        }
        final ExpressionNode anchorNode = compiler.parseExpression(spec.anchorExpressionSql);
        if (anchorNode == null) {
            throw CairoException.critical(0)
                    .put("live view anchor expression failed to parse [view=").put(viewName)
                    .put(", sql=").put(spec.anchorExpressionSql)
                    .put(']');
        }
        final IntList partitionColumnIndexes = new IntList(spec.partitionColumnNames.size());
        for (int i = 0, n = spec.partitionColumnNames.size(); i < n; i++) {
            final String name = spec.partitionColumnNames.getQuick(i);
            final int index = windowInputMetadata.getColumnIndexQuiet(name);
            if (index < 0) {
                throw CairoException.nonCritical()
                        .put("partition column not found in projected metadata [column=").put(name).put(']');
            }
            partitionColumnIndexes.add(index);
        }
        final Function function = parseFunction(configuration, functionFactoryCache, anchorNode, windowInputMetadata, LiveViewCompileMode.REFRESH, executionContext);
        try {
            final int timestampIndex = windowInputMetadata.getTimestampIndex();
            return new LiveViewAnchor(
                    spec.windowName,
                    function,
                    partitionColumnIndexes,
                    timestampIndex >= 0 && isMonotone(anchorNode, windowInputMetadata, timestampIndex),
                    anchorPlan(spec, anchorNode, windowInputMetadata, windowFunctions, anchorableWindowFunctions)
            );
        } catch (Throwable th) {
            Misc.free(function);
            throw th;
        }
    }

    /**
     * Compiles the anchor of a live view being created against the base columns its SELECT reads, and checks the
     * compiled function. The stored text is not the statement's, so the compile positions its errors in a text the
     * CREATE statement does not contain: each error it positions is reported at the anchor's token in the statement
     * instead, and a check of the function at the ANCHOR keyword.
     */
    public static void validate(
            CairoConfiguration configuration,
            FunctionFactoryCache functionFactoryCache,
            SqlCompiler compiler,
            LiveViewDefinition.LvAnchorSpec anchor,
            RecordMetadata baseScanMetadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final Function anchorFn;
        try {
            final ExpressionNode anchorNode = compiler.parseExpression(anchor.anchorExpressionSql);
            // ExpressionNode.toSqlSink() quotes every name that had quotes, so the text holds a token
            assert anchorNode != null : anchor.anchorExpressionSql;
            anchorFn = parseFunction(configuration, functionFactoryCache, anchorNode, baseScanMetadata, LiveViewCompileMode.CREATE, executionContext);
        } catch (SqlException e) {
            e.setPosition(anchor.anchorExpressionPosition);
            throw e;
        } catch (ImplicitCastException e) {
            throw e.position(anchor.anchorExpressionPosition);
        } catch (CairoException e) {
            // Only CairoException itself is created per throw and positioned in the compiled text. A subclass carries
            // no such position, and PoolClosedException.INSTANCE and the fiber-local EntryLockedException /
            // LimitOverflowException flyweights never reset theirs, so writing one would leak into later throws.
            if (e.getClass() == CairoException.class) {
                e.position(anchor.anchorExpressionPosition);
            }
            throw e;
        }
        try {
            validatePurity(anchorFn, anchor.anchorPosition, true);
        } finally {
            Misc.free(anchorFn);
        }
    }

    /**
     * The node form of {@link LiveViewCheckpointFunctionCompiler#anchorPlan}, over the parsed anchor text. The two
     * synthesized DAILY calls carry their origin as a cast, so it is read from the definition's
     * {@code anchorDailyTimeUs} instead.
     */
    private static @Nullable LiveViewCheckpointAnchorPlan anchorPlan(
            @NotNull LiveViewDefinition.LvAnchorSpec spec,
            @NotNull ExpressionNode anchorNode,
            @NotNull RecordMetadata projectedMetadata,
            @NotNull ObjList<WindowFunction> windowFunctions,
            @Nullable ObjList<WindowFunction> anchorableWindowFunctions
    ) {
        final int timestampIndex = projectedMetadata.getTimestampIndex();
        if (timestampIndex == -1 || anchorNode.type != ExpressionNode.FUNCTION
                || anchorNode.token == null
                || !LiveViewCheckpointFunctionCompiler.isAnchorSegmentLocal(windowFunctions, anchorableWindowFunctions)) {
            return null;
        }
        final boolean isZonedFloor =
                Chars.equalsIgnoreCase(anchorNode.token, TimestampFloorFromOffsetUtcFunctionFactory.NAME);
        if (!isZonedFloor && !Chars.equalsIgnoreCase(anchorNode.token, TimestampFloorFunctionFactory.NAME)) {
            return null;
        }
        final ExpressionNode unitNode;
        final ExpressionNode timestampNode;
        final long segmentOffset;
        final CharSequence timeZone;
        final int timestampType = projectedMetadata.getTimestampType();
        if (!isZonedFloor && anchorNode.paramCount == 2) {
            // Two children live in lhs/rhs, in the order they were written.
            unitNode = anchorNode.lhs;
            timestampNode = anchorNode.rhs;
            segmentOffset = 0;
            timeZone = null;
        } else if (!isZonedFloor && anchorNode.paramCount == 3 && anchorNode.args.size() == 3
                && spec.anchorKind == WindowExpression.ANCHOR_KIND_DAILY) {
            // Three or more children live in args, inverted, so the first written
            // argument is the last entry.
            unitNode = anchorNode.args.getQuick(2);
            timestampNode = anchorNode.args.getQuick(1);
            if (!ColumnType.isTimestamp(timestampType)) {
                return null;
            }
            segmentOffset = LiveViewCheckpointFunctionCompiler.dailyAnchorOrigin(spec.anchorDailyTimeUs, timestampType);
            timeZone = null;
        } else if (isZonedFloor && anchorNode.paramCount == 5 && anchorNode.args.size() == 5
                && spec.anchorKind == WindowExpression.ANCHOR_KIND_DAILY
                && spec.anchorDailyTimeZone != null) {
            // The same inverted args, two entries deeper: unit, ts, origin, offset, zone.
            unitNode = anchorNode.args.getQuick(4);
            timestampNode = anchorNode.args.getQuick(3);
            // A hand-written ANCHOR EXPRESSION could name another zone or offset, and a plan
            // ignoring them would describe a grid the runtime does not use.
            if (!ColumnType.isTimestamp(timestampType)
                    || !isQuotedConstant(anchorNode.args.getQuick(1), UTC_ZERO_OFFSET)
                    || !isQuotedConstant(anchorNode.args.getQuick(0), spec.anchorDailyTimeZone)) {
                return null;
            }
            segmentOffset = LiveViewCheckpointFunctionCompiler.dailyAnchorOrigin(spec.anchorDailyTimeUs, timestampType);
            timeZone = spec.anchorDailyTimeZone;
        } else {
            return null;
        }
        if (timestampNode == null || timestampNode.type != ExpressionNode.LITERAL
                || timestampNode.token == null
                || SqlUtil.getColumnIndexQuiet(projectedMetadata, timestampNode.token) != timestampIndex) {
            return null;
        }
        if (unitNode == null || unitNode.type != ExpressionNode.CONSTANT || unitNode.token == null
                || !Chars.isQuoted(unitNode.token) || unitNode.token.length() < 3) {
            return null;
        }
        return LiveViewCheckpointFunctionCompiler.segmentPlan(unitNode.token, 1, unitNode.token.length() - 1, segmentOffset,
                timestampType, timeZone);
    }

    /**
     * Whether {@code node} and its subtree read no column: every leaf is a constant, or a literal that names no
     * column of the input. A null-token literal reads as a reference, the safe direction.
     */
    private static boolean containsNoColumnReference(ExpressionNode node, RecordMetadata projectedMeta) {
        if (node == null) {
            return true;
        }
        if (node.type == ExpressionNode.LITERAL) {
            return node.token != null && projectedMeta.getColumnIndexQuiet(node.token) < 0;
        }
        // paramCount <= 2 stores children in lhs/rhs; > 2 stores them in args.
        if (node.paramCount > 2) {
            for (int i = 0, n = node.args.size(); i < n; i++) {
                if (!containsNoColumnReference(node.args.getQuick(i), projectedMeta)) {
                    return false;
                }
            }
            return true;
        }
        return containsNoColumnReference(node.lhs, projectedMeta)
                && containsNoColumnReference(node.rhs, projectedMeta);
    }

    /**
     * Whether the period argument of a three-argument {@code dateadd}, its first written argument and so the last
     * entry of its inverted args, is a quoted single-character fixed-duration unit.
     */
    private static boolean hasConstFixedDurationPeriod(ExpressionNode node) {
        final ExpressionNode period = node.args.getLast();
        if (period == null || period.type != ExpressionNode.CONSTANT || period.token == null) {
            return false;
        }
        final CharSequence token = period.token;
        if (token.length() != 3 || !Chars.isQuoted(token)) {
            return false;
        }
        return CommonUtils.isFixedDurationUnit(token.charAt(1));
    }

    /**
     * Whether an allowlisted monotone call has exactly one monotone argument and no other argument reading a column.
     */
    private static boolean hasSingleMonotoneArgRestConstant(ExpressionNode node, RecordMetadata projectedMeta, int tsIndex) {
        int monotoneArgs = 0;
        // paramCount <= 2 stores children in lhs/rhs; > 2 stores them in args.
        if (node.paramCount > 2) {
            for (int i = 0, n = node.args.size(); i < n; i++) {
                final ExpressionNode arg = node.args.getQuick(i);
                if (isMonotone(arg, projectedMeta, tsIndex)) {
                    monotoneArgs++;
                } else if (!containsNoColumnReference(arg, projectedMeta)) {
                    return false;
                }
            }
        } else {
            for (int i = 0; i < 2; i++) {
                final ExpressionNode arg = i == 0 ? node.lhs : node.rhs;
                if (arg == null) {
                    continue;
                }
                if (isMonotone(arg, projectedMeta, tsIndex)) {
                    monotoneArgs++;
                } else if (!containsNoColumnReference(arg, projectedMeta)) {
                    return false;
                }
            }
        }
        return monotoneArgs == 1;
    }

    /**
     * The node form of {@link LiveViewCheckpointFunctionCompiler#isAnchorMonotone}, over the parsed anchor text.
     */
    private static boolean isMonotone(ExpressionNode node, RecordMetadata projectedMeta, int tsIndex) {
        if (node == null) {
            return false;
        }
        if (node.type == ExpressionNode.LITERAL) {
            return node.token != null && projectedMeta.getColumnIndexQuiet(node.token) == tsIndex;
        }
        if (node.type != ExpressionNode.FUNCTION || node.token == null) {
            return false;
        }
        if (node.paramCount == 2
                && (Chars.equalsIgnoreCase(node.token, "timestamp_floor")
                || Chars.equalsIgnoreCase(node.token, "date_trunc"))) {
            return hasSingleMonotoneArgRestConstant(node, projectedMeta, tsIndex);
        }
        if (node.paramCount == 3 && Chars.equalsIgnoreCase(node.token, "dateadd")
                && hasConstFixedDurationPeriod(node)) {
            return hasSingleMonotoneArgRestConstant(node, projectedMeta, tsIndex);
        }
        return false;
    }

    /**
     * Whether {@code node} is the quoted string literal {@code expected}.
     */
    private static boolean isQuotedConstant(@Nullable ExpressionNode node, @NotNull CharSequence expected) {
        if (node == null || node.type != ExpressionNode.CONSTANT || node.token == null) {
            return false;
        }
        final CharSequence token = node.token;
        return Chars.isQuoted(token)
                && Chars.equals(token, 1, token.length() - 1, expected, 0, expected.length());
    }

    private static Function parseFunction(
            CairoConfiguration configuration,
            FunctionFactoryCache functionFactoryCache,
            ExpressionNode anchorNode,
            RecordMetadata metadata,
            LiveViewCompileMode mode,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final FunctionParser functionParser = new FunctionParser(configuration, functionFactoryCache);
        final LiveViewCompileMode previousMode = executionContext.getLiveViewCompileMode();
        executionContext.setLiveViewCompileMode(mode);
        try {
            return functionParser.parseFunction(anchorNode, metadata, executionContext);
        } finally {
            executionContext.setLiveViewCompileMode(previousMode);
        }
    }

    /**
     * Rejects, at the ANCHOR keyword, an anchor that folds to a constant, returns a type other than TIMESTAMP, LONG or
     * INT, or holds a random, runtime-constant, non-deterministic or aggregate function. Checks fire on a function
     * before its arguments.
     */
    private static void validatePurity(Function fn, int rootPosition, boolean isTopLevel) throws SqlException {
        if (fn == null) {
            return;
        }
        if (isTopLevel) {
            if (fn.isConstant()) {
                throw SqlException.$(rootPosition, "ANCHOR EXPRESSION must not be a constant");
            }
            final int tag = ColumnType.tagOf(fn.getType());
            if (tag != ColumnType.TIMESTAMP && tag != ColumnType.LONG && tag != ColumnType.INT) {
                throw SqlException.$(rootPosition, "ANCHOR EXPRESSION must return TIMESTAMP, LONG, or INT; got ")
                        .put(ColumnType.nameOf(fn.getType()));
            }
        }
        if (fn.isRandom() || fn.isRuntimeConstant() || fn.isNonDeterministic()) {
            throw SqlException.$(rootPosition, "ANCHOR EXPRESSION must be deterministic; ")
                    .put(fn.getName()).put("() is not allowed");
        }
        if (fn instanceof GroupByFunction) {
            throw SqlException.$(rootPosition, "ANCHOR EXPRESSION must not contain aggregation; ")
                    .put(fn.getName()).put("() is not allowed");
        }
        if (fn instanceof UnaryFunction u) {
            validatePurity(u.getArg(), rootPosition, false);
        } else if (fn instanceof BinaryFunction b) {
            validatePurity(b.getLeft(), rootPosition, false);
            validatePurity(b.getRight(), rootPosition, false);
        } else if (fn instanceof TernaryFunction t) {
            validatePurity(t.getLeft(), rootPosition, false);
            validatePurity(t.getCenter(), rootPosition, false);
            validatePurity(t.getRight(), rootPosition, false);
        } else if (fn instanceof MultiArgFunction m) {
            final ObjList<Function> args = m.args();
            if (args != null) {
                for (int i = 0, n = args.size(); i < n; i++) {
                    validatePurity(args.getQuick(i), rootPosition, false);
                }
            }
        }
    }
}
