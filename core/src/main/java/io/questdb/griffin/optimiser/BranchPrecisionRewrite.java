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

package io.questdb.griffin.optimiser;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.TimestampPrecisionUse;
import io.questdb.griffin.engine.functions.bool.GuardedFilterFunctionFactory;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.Chars;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;

/**
 * Rewrites a conjunct over the designated timestamp of a set operation into the conjunct a branch evaluates over its
 * own column of that position, when the branch reads it at a coarser temporal type than the operation: DATE or
 * TIMESTAMP under a TIMESTAMP_NS operation, DATE under a TIMESTAMP one. The operation widens the branch's values
 * exactly, so the rewrite keeps the conjunct's meaning wherever the conjunct reads the column only as an instant:
 * <ul>
 * <li>an instant is the column, a cast of an instant to DATE or a timestamp, or a call that returns the same instant
 * at every precision ({@link TimestampPrecisionUse#PRESERVING}) over instants and exact arguments;</li>
 * <li>a comparison, IN or BETWEEN is exact when it compares instants only with each other and with timestamp values,
 * see {@link #isTimestampValue}, and an IN reads no runtime text, see {@link #isMemberReadAtBranch};</li>
 * <li>a call whose value does not depend on the precision ({@link TimestampPrecisionUse#INVARIANT}) is exact over
 * instants and exact arguments, and any other call is exact when every argument is exact or reads no column.</li>
 * </ul>
 * Every call over the column binds again over the branch's column through {@link OptimiserContext#bindCall}, as the
 * same SQL would bind at the branch's precision, so a comparison with a constant of the operation's precision takes the
 * binder's exact rounding: a lower bound rounds up and an upper bound down, an equality with a value the branch cannot
 * hold folds to false and its negation to true, and an IN element the branch cannot hold drops out. A conversion the
 * call's binding inserted for the operation's column gives way to the column it converts, see {@link #spelledArgument};
 * a value keeps what the binding made of it at the operation's type: a constant rounded to the operation's precision,
 * which rounds again to the branch's as the comparison reads it, and the conversion of runtime-constant text, which
 * reads the text by the rule a comparison with the operation's type reads it by, so the branch keeps the rows and
 * fails on the text the conjunct above the set keeps and fails on, although a DATE reads text that a TIMESTAMP rejects.
 * Parts that read no column are copied, so the branch filter shares no description with the conjunct.
 */
final class BranchPrecisionRewrite {
    // The expression reads the column as a value that does not depend on the precision.
    private static final int EXACT = 1;
    // The expression is an instant of the column, see the class comment.
    private static final int INSTANT = 2;
    // The expression reads the column at the operation's precision, or reads a sub-query.
    private static final int NOT_EXACT = 0;
    // The expression reads no column.
    private static final int VALUE = 3;
    private final OptimiserContext context;
    private int branchColumnId;
    private int branchType;
    private int columnId;

    BranchPrecisionRewrite(OptimiserContext context) {
        this.context = context;
    }

    /**
     * Whether a set operation of {@code type} widens a branch column of {@code branchType} exactly: a DATE under a
     * timestamp, or a TIMESTAMP under a TIMESTAMP_NS.
     */
    static boolean isWidenedTemporal(int branchType, int type) {
        return branchType == ColumnType.DATE ? ColumnType.isTimestamp(type)
                : ColumnType.isTimestampMicro(branchType) && ColumnType.isTimestampNano(type);
    }

    /**
     * The conjunct, which reads only the operation's column {@code columnId}, over the column at {@code columnIndex}
     * of the branch's {@code output}, whose type the operation widens exactly, see {@link #isWidenedTemporal}; null
     * when the conjunct reads the column at the operation's precision.
     */
    BoundExpression rewrite(BoundExpression conjunct, int columnId, OutputSchema output, int columnIndex) throws SqlException {
        this.columnId = columnId;
        branchColumnId = output.getColumnId(columnIndex);
        branchType = output.getColumnType(columnIndex);
        return classify(conjunct) == EXACT ? rebuild(conjunct, output) : null;
    }

    private static boolean isComparison(FunctionExpression call) {
        return call.getComparisonOperator() != null || call.isMembershipTest() || SqlKeywords.isBetweenKeyword(call.getName());
    }


    // A cast to DATE or microsecond TIMESTAMP; explicit widening to TIMESTAMP_NS can fail on out-of-range instants.
    private static boolean isTemporalCast(FunctionExpression call) {
        final int target = call.getDataType();
        return call.isCast() && (target == ColumnType.DATE || ColumnType.isTimestampMicro(target));
    }

    private static long intStride(ConstantExpression constant) {
        if (constant.isNull()) {
            return Numbers.LONG_NULL;
        }
        return switch (ColumnType.tagOf(constant.getDataType())) {
            case ColumnType.BYTE, ColumnType.SHORT -> constant.getLongValue();
            case ColumnType.INT -> Numbers.intToLong((int) constant.getLongValue());
            case ColumnType.LONG -> constant.getLongValue();
            default -> Numbers.LONG_NULL;
        };
    }

    private static char unitChar(ConstantExpression constant) {
        if (constant.isNull()) {
            return 0;
        }
        if (constant.getDataType() == ColumnType.CHAR) {
            return constant.getCharValue();
        }
        final CharSequence text = constant.getText();
        return text != null && text.length() == 1 ? text.charAt(0) : 0;
    }

    /**
     * Whether a temporal call returning {@code TIMESTAMP_NS} can diverge in value (turning a valid
     * microsecond/DATE result into {@code NULL} on nanosecond range underflow/overflow, e.g.
     * {@code date_trunc('millennium', '2000-06-01')} or {@code timestamp_floor('500y', '2000-06-01')})
     * when rewritten to run at the coarser branch type.
     */
    private static boolean isPrecisionRangeDivergent(FunctionExpression call) {
        if (!ColumnType.isTimestampNano(call.getDataType())) {
            return false;
        }
        final ScalarLowering.Operation op = call.getOverload().getScalarLowering();
        if (op == null) {
            return false;
        }
        return switch (op) {
            case DATE_TRUNC -> {
                if (call.getArgumentCount() < 1 || !(call.argumentAt(0) instanceof ConstantExpression unitConst)) {
                    yield true;
                }
                final CharSequence unit = unitConst.getText();
                yield unit == null || unit.isEmpty()
                        || Chars.startsWithIgnoreCase(unit, "millennium")
                        || Chars.startsWithIgnoreCase(unit, "centur")
                        || Chars.startsWithIgnoreCase(unit, "decade")
                        || Chars.startsWithIgnoreCase(unit, "year")
                        || Chars.startsWithIgnoreCase(unit, "quarter")
                        || Chars.startsWithIgnoreCase(unit, "month")
                        || Chars.startsWithIgnoreCase(unit, "week")
                        || Chars.startsWithIgnoreCase(unit, "day");
            }
            case TIMESTAMP_FLOOR -> {
                if (call.getArgumentCount() < 1 || !(call.argumentAt(0) instanceof ConstantExpression unitConst)) {
                    yield true;
                }
                yield isFloorStrideDivergent(unitConst);
            }
            case TIMESTAMP_FLOOR_FROM, TIMESTAMP_FLOOR_OFFSET, TIMESTAMP_FLOOR_OFFSET_UTC -> true;
            case TIMESTAMP_CEIL -> {
                if (call.getArgumentCount() < 1 || !(call.argumentAt(0) instanceof ConstantExpression unitConst)) {
                    yield true;
                }
                final char unit = unitChar(unitConst);
                yield unit == 0 || unit == 'y' || unit == 'M' || unit == 'w' || unit == 'd';
            }
            case DATEADD -> {
                if (call.getArgumentCount() < 3
                        || !(call.argumentAt(0) instanceof ConstantExpression unitConst)
                        || !(call.argumentAt(1) instanceof ConstantExpression strideConst)) {
                    yield true;
                }
                yield isStepDivergent(unitChar(unitConst), intStride(strideConst));
            }
            case DATEADD_WITH_TIMEZONE -> {
                if (call.getArgumentCount() < 4
                        || !(call.argumentAt(0) instanceof ConstantExpression unitConst)
                        || !(call.argumentAt(1) instanceof ConstantExpression strideConst)
                        || !(call.argumentAt(3) instanceof ConstantExpression)) {
                    yield true;
                }
                yield isStepDivergent(unitChar(unitConst), intStride(strideConst));
            }
            default -> false;
        };
    }

    private static boolean isFloorStrideDivergent(ConstantExpression unitConst) {
        if (unitConst.isNull()) {
            return true;
        }
        final CharSequence str = unitConst.getChars();
        if (str == null || str.isEmpty()) {
            return true;
        }
        final char unit = str.charAt(str.length() - 1);
        final long stride;
        if (str.length() == 1) {
            stride = 1;
        } else {
            try {
                stride = Numbers.parseInt(str, 0, str.length() - 1);
            } catch (NumericException e) {
                return true;
            }
        }
        return stride <= 0 || isStepDivergent(unit, stride);
    }

    private static boolean isStepDivergent(char unit, long stride) {
        if (unit == 0 || stride == Numbers.LONG_NULL) {
            return true;
        }
        return switch (unit) {
            case 'h', 'H' -> stride < -24 || stride > 24;
            case 'm' -> stride < -1_440 || stride > 1_440;
            case 's' -> stride < -86_400 || stride > 86_400;
            case 'T' -> stride < -86_400_000L || stride > 86_400_000L;
            case 'U', 'u' -> stride < -86_400_000_000L || stride > 86_400_000_000L;
            case 'n' -> stride < -86_400_000_000_000L || stride > 86_400_000_000_000L;
            default -> true;
        };
    }

    /**
     * Whether the value, which reads no column, compares with an instant at the branch's precision as it does at the
     * operation's: a DATE or timestamp value, NULL, or text, which a comparison reads at the precision it spells, see
     * {@link FunctionFactory#getTemporalReading}. A number reads as a raw value of the operand's precision, so it is
     * not one.
     */
    private static boolean isTimestampValue(BoundExpression value) {
        final int type = value.getDataType();
        return type == ColumnType.DATE || ColumnType.isTimestamp(type) || ColumnType.isNull(type) || ColumnType.isVarcharOrString(type);
    }

    /**
     * How the call's value depends on the precision of its TIMESTAMP argument, as its overload's factory answers for
     * its bound first argument. The call reads an instant, so it has an argument.
     */
    private static TimestampPrecisionUse precisionUse(FunctionExpression call) {
        return call.getOverload().getFactory().getTimestampPrecisionUse(call.argumentAt(0));
    }

    private int classify(BoundExpression expression) {
        return switch (expression) {
            case ColumnExpression column -> {
                assert column.getColumnId() == columnId : "set conjunct reads another column";
                yield INSTANT;
            }
            case FunctionExpression call -> classifyCall(call);
            case ConstantExpression _, BindVariableExpression _, TypeExpression _ -> VALUE;
            // A sub-query reads as a cursor, which is no timestamp value, so the conjunct stays above the branch;
            // decorrelation has removed every outer column.
            case CursorExpression _, OuterColumnExpression _ -> NOT_EXACT;
        };
    }

    /**
     * The argument as the call over the branch's column reads it: a conversion the binding inserted for the operation's
     * column, see {@link FunctionExpression#isConversion()}, gives way to the column it converts, since the call bound
     * again over the branch's column decides the conversion for that column; a conversion of a value stays.
     */
    private BoundExpression spelledArgument(FunctionExpression call, int index) {
        final BoundExpression argument = call.argumentAt(index);
        return argument instanceof FunctionExpression conversion && conversion.isConversion() && LogicalPlans.readsColumn(conversion, columnId)
                ? conversion.argumentAt(0) : argument;
    }

    /**
     * Whether a membership test reads its text over the branch's column as it reads it over the operation's: an IN reads
     * text by its key's type, its epoch unit and its errors included, so runtime text reads otherwise over a column of
     * another type, while constant text carries the intervals its binding parsed, which the branch adopts at its
     * precision, see {@link IntervalSearch#atKeyType}, but for a date variable at another precision.
     */
    private boolean isMemberReadAtBranch(FunctionExpression call) {
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression argument = spelledArgument(call, i);
            if (argument instanceof ConstantExpression constant) {
                final IntervalSearch search = constant.getIntervalSearch();
                if (search != null && !search.isConvertibleTo(branchType)) {
                    return false;
                }
            } else if (ColumnType.isVarcharOrString(argument.getDataType())) {
                return false;
            }
        }
        return true;
    }

    private int classifyCall(FunctionExpression call) {
        boolean hasInstant = false;
        boolean isExact = true;
        boolean isTimestampCompared = true;
        boolean isValue = true;
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression argument = spelledArgument(call, i);
            final int kind = classify(argument);
            hasInstant |= kind == INSTANT;
            isExact &= kind != NOT_EXACT;
            isTimestampCompared &= kind == INSTANT || kind == VALUE && isTimestampValue(argument);
            isValue &= kind == VALUE;
        }
        if (isValue) {
            return VALUE;
        }
        if (!isExact) {
            return NOT_EXACT;
        }
        if (!hasInstant) {
            return EXACT;
        }
        if (isComparison(call)) {
            return isTimestampCompared && (!call.isMembershipTest() || isMemberReadAtBranch(call)) ? EXACT : NOT_EXACT;
        }
        if (isTemporalCast(call)) {
            return INSTANT;
        }
        if (isPrecisionRangeDivergent(call)) {
            return NOT_EXACT;
        }
        return switch (precisionUse(call)) {
            case PRESERVING -> INSTANT;
            case INVARIANT -> EXACT;
            case DEPENDENT -> NOT_EXACT;
        };
    }

    /**
     * The expression over the branch's column: the column itself, a copy of a part that reads no column, or a call
     * bound again over its rebuilt arguments, which wait on {@link OptimiserContext#getCallArguments} until the last of
     * them is rebuilt, as rebuilding one binds the calls beneath it above them. No name binds an AND of more than two
     * conjuncts or a guarded filter, so the rewriter joins their rebuilt arguments.
     */
    private BoundExpression rebuild(BoundExpression expression, OutputSchema output) throws SqlException {
        if (expression instanceof ColumnExpression column) {
            return context.column(branchColumnId, branchType, column.getPosition());
        }
        if (!(expression instanceof FunctionExpression call) || !LogicalPlans.readsColumn(call, columnId)) {
            return context.getRewriter().copy(expression);
        }
        if (call.isAnd()) {
            BoundExpression conjunction = null;
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                conjunction = context.getRewriter().combineConjunction(conjunction, rebuild(call.argumentAt(i), output), call.getPosition());
            }
            return conjunction;
        }
        if (GuardedFilterFunctionFactory.isGuardedFilter(call)) {
            return context.getRewriter().newGuardedFilter(
                    context.getRewriter().copy(GuardedFilterFunctionFactory.guardOf(call)),
                    rebuild(GuardedFilterFunctionFactory.filterOf(call), output)
            );
        }
        final ObjList<BoundExpression> arguments = context.getCallArguments();
        final int base = arguments.size();
        try {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                final BoundExpression argument = rebuild(spelledArgument(call, i), output);
                arguments.add(argument);
            }
            return context.bindCall(call.getName(), call.getPosition(), base, output);
        } finally {
            arguments.setPos(base);
        }
    }
}
