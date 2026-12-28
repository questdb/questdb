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


package io.questdb.griffin.batch;

import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.batch.plan.BatchFallibility;
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.std.Decimals;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The most digits a decimal value of an expression has, which can be fewer than the precision of its type: the type of
 * a product takes the greatest precision whatever its operands hold, see
 * {@link io.questdb.griffin.ResultTypes#decimalProduct}. A value of a decimal type has at most the digits of the
 * type's precision, and a value of an integer type the digits of its largest value; a column that a projection computes
 * holds the values of its expression, a key of a GROUP BY those of the key's, and an aggregate that picks one of the
 * values of its argument, or adds them up, has their digits, see {@link #ofOutput}. A sum, a difference or a product of decimals, a negation or an absolute value of
 * one, a CASE, a SWITCH or a COALESCE of decimal values, and a cast of a decimal or an integer to a decimal, whose
 * result has room for every result of its operands' digits, see {@link #isExact}, computes the result exactly and cannot
 * fail: the planner reads both facts, the first to tell which aggregates add up the same sum
 * in any order, see {@link BatchAggregateCompiler#mergeRule}, and the second to tell which calls cannot fail, see
 * {@link BatchFallibility#canCallFail} and {@link BatchFallibility#canFail}.
 */
public final class DecimalDigits {
    // the digits of the largest Decimal64, through which a sum or a difference of a type of at most 8 bytes computes
    private static final int NARROW_DIGITS = 18;
    private static final int UNKNOWN = -1;

    private DecimalDigits() {
    }

    /**
     * Whether {@code call} is decimal arithmetic or a choice of decimal values whose result has room for every result of
     * its operands' digits, so that it computes the result exactly and cannot fail but where an operand does:
     * <ul>
     *     <li>a sum, a difference or a product whose digits fit the result's type and the decimal its operation
     *     computes through, at most 18 digits for a sum or a difference of a type of at most 8 bytes and
     *     {@link Decimals#MAX_PRECISION} otherwise, and whose product's scale is at most {@link Decimals#MAX_SCALE};</li>
     *     <li>a negation or an absolute value, which keeps the digits and the scale of its operand, whose range is
     *     symmetric;</li>
     *     <li>a CASE, a SWITCH or a COALESCE whose values each fit the result's precision at the result's scale, to
     *     which the choice rescales them;</li>
     *     <li>a cast of a decimal or an integer whose value fits the result's precision at the result's scale, which is
     *     at least the value's own, so that the cast rescales it without rounding.</li>
     * </ul>
     * The digits of each operand are those of its type, see {@link #of}.
     */
    public static boolean isExact(FunctionExpression call) {
        return computedDigits(null, call) != UNKNOWN;
    }

    /**
     * Whether {@code call}, an expression over the output of {@code input}, is exact, see {@link #isExact}, where its
     * operands have the digits of their values, see {@link #of}.
     */
    public static boolean isExact(LogicalPlan input, FunctionExpression call) {
        return computedDigits(input, call) != UNKNOWN;
    }

    /**
     * The most digits of a value of {@code value}, an expression over the output of {@code input}, or -1 when neither
     * the expression nor its type tells any: the digits of the values of the expression that computes a column, which the
     * projection or the aggregate that owns it holds, see {@link LogicalPlans#columnOwner}, and of the result of an exact
     * call, see {@link #isExact}, and of an INT or a LONG constant, else the precision of a decimal type, and the digits of
     * the largest value of an integer type.
     * A null {@code input} follows no column.
     */
    public static int of(@Nullable LogicalPlan input, BoundExpression value) {
        if (input != null && value instanceof ColumnExpression column && !column.isCast()) {
            final LogicalPlan owner = LogicalPlans.columnOwner(input, column.getColumnId());
            final int index = owner.getOutput().getColumnIndexById(column.getColumnId());
            if (index >= 0 && owner instanceof ProjectPlan project) {
                return project.hasValueFacts() ? project.getValueDigits(index) : of(project.getChild(), project.getExpressions().getQuick(index));
            }
            if (index >= 0 && owner instanceof AggregatePlan aggregate) {
                return aggregate.hasValueDigits() ? aggregate.getValueDigits(index) : ofOutput(aggregate, index);
            }
        }
        if (value instanceof FunctionExpression call) {
            final int digits = computedDigits(input, call);
            if (digits != UNKNOWN) {
                return digits;
            }
        }
        final int type = value.getDataType();
        if (value instanceof ConstantExpression constant && (type == ColumnType.INT || type == ColumnType.LONG)) {
            return constant.isNull() ? 0 : digitsOf(constant.getLongValue());
        }
        return typeDigits(type);
    }

    /**
     * The most digits of a value of the output column at {@code index} of {@code aggregate}, whose keys come first, or
     * -1, see {@link #of}.
     */
    public static int ofOutput(AggregatePlan aggregate, int index) {
        final ObjList<BoundExpression> keys = aggregate.getGroupingExpressions();
        assert aggregate.getOutput().getColumnCount() == keys.size() + aggregate.getAggregates().size();
        final LogicalPlan input = aggregate.getChild();
        return index < keys.size() ? of(input, keys.getQuick(index))
                : aggregateDigits(input, aggregate.getAggregates().getQuick(index - keys.size()));
    }

    /**
     * The digits of the result of {@code call}, an aggregate over the output of {@code input}: those of the values of its
     * argument where it picks one of them, those and the digits of the number of rows of a group for their sum, and those
     * of its type otherwise.
     */
    private static int aggregateDigits(LogicalPlan input, FunctionExpression call) {
        final int type = call.getDataType();
        final AggregateLowering.Family family = call.withoutAggregateFilters().getOverload().getAggregateLowering();
        if (family == null || !ColumnType.isDecimal(type)) {
            return typeDigits(type);
        }
        final int extraDigits = switch (family) {
            case FIRST, FIRST_NOT_NULL, LAST, LAST_NOT_NULL, MAX, MIN -> 0;
            case SUM -> BatchAggregateCompiler.GROUP_COUNT_DIGITS;
            default -> UNKNOWN;
        };
        final int digits = extraDigits == UNKNOWN ? UNKNOWN
                : rescaledDigits(input, call.withoutAggregateFilters().argumentAt(0), ColumnType.getDecimalScale(type));
        return digits == UNKNOWN ? typeDigits(type) : Math.min(digits + extraDigits, ColumnType.getDecimalPrecision(type));
    }

    private static int arithmeticDigits(@Nullable LogicalPlan input, FunctionExpression call, boolean isProduct) {
        if (call.getArgumentCount() != 2) {
            return UNKNOWN;
        }
        final BoundExpression left = call.argumentAt(0);
        final BoundExpression right = call.argumentAt(1);
        final int leftDigits = of(input, left);
        final int rightDigits = of(input, right);
        if (leftDigits == UNKNOWN || rightDigits == UNKNOWN) {
            return UNKNOWN;
        }
        final int leftScale = scaleOf(left.getDataType());
        final int rightScale = scaleOf(right.getDataType());
        final int type = call.getDataType();
        final int digits;
        final int capacity;
        if (isProduct) {
            // the product of values of at most p and q digits has at most p + q digits, at the sum of the scales
            if (leftScale + rightScale > Decimals.MAX_SCALE) {
                return UNKNOWN;
            }
            digits = leftDigits + rightDigits;
            capacity = Decimals.MAX_PRECISION;
        } else {
            // the operands rescale to the larger scale, and their sum carries one more integer digit than the wider
            digits = Math.max(leftDigits - leftScale, rightDigits - rightScale) + Math.max(leftScale, rightScale) + 1;
            capacity = ColumnType.sizeOf(type) <= Long.BYTES ? NARROW_DIGITS : Decimals.MAX_PRECISION;
        }
        return digits <= Math.min(capacity, ColumnType.getDecimalPrecision(type)) ? digits : UNKNOWN;
    }

    /**
     * The digits of a cast of {@code call}'s value to the decimal type of its result: those of the value rescaled to
     * the result's scale, which the result's precision must hold.
     */
    private static int castDigits(@Nullable LogicalPlan input, FunctionExpression call) {
        final int digits = rescaledDigits(input, call.argumentAt(0), ColumnType.getDecimalScale(call.getDataType()));
        return digits != UNKNOWN && digits <= ColumnType.getDecimalPrecision(call.getDataType()) ? digits : UNKNOWN;
    }

    /**
     * The digits of a choice whose values are its arguments from {@code first} on, every {@code step}, and then its
     * last argument, the value of ELSE, with {@code hasElse}: the most digits of a value rescaled to the result's scale.
     * The arguments of a CASE are pairs of a condition and its value, those of a SWITCH its key and then pairs of a
     * constant and its value, and those of a COALESCE all values.
     */
    private static int choiceDigits(@Nullable LogicalPlan input, FunctionExpression call, int first, int step, boolean hasElse) {
        final int type = call.getDataType();
        final int scale = ColumnType.getDecimalScale(type);
        final int count = call.getArgumentCount();
        final int values = hasElse ? count - 1 : count;
        int digits = 0;
        for (int i = first; i < values; i += step) {
            final int valueDigits = rescaledDigits(input, call.argumentAt(i), scale);
            if (valueDigits == UNKNOWN) {
                return UNKNOWN;
            }
            digits = Math.max(digits, valueDigits);
        }
        if (hasElse) {
            final int elseDigits = rescaledDigits(input, call.argumentAt(count - 1), scale);
            if (elseDigits == UNKNOWN) {
                return UNKNOWN;
            }
            digits = Math.max(digits, elseDigits);
        }
        return digits <= ColumnType.getDecimalPrecision(type) ? digits : UNKNOWN;
    }

    private static int computedDigits(@Nullable LogicalPlan input, FunctionExpression call) {
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        if (operation == null || !ColumnType.isDecimal(call.getDataType())) {
            return UNKNOWN;
        }
        return switch (operation) {
            case ADD_DECIMAL, SUB_DECIMAL -> arithmeticDigits(input, call, false);
            case MUL_DECIMAL -> arithmeticDigits(input, call, true);
            case ABS_DECIMAL, NEG_DECIMAL -> signDigits(input, call);
            case CASE -> choiceDigits(input, call, 1, 2, (call.getArgumentCount() & 1) != 0);
            case SWITCH -> choiceDigits(input, call, 2, 2, (call.getArgumentCount() & 1) == 0);
            case COALESCE -> choiceDigits(input, call, 0, 1, false);
            case CAST -> castDigits(input, call);
            default -> UNKNOWN;
        };
    }

    private static int digitsOf(long value) {
        int digits = 1;
        while ((value /= 10) != 0) {
            digits++;
        }
        return digits;
    }

    /**
     * The digits of {@code value} rescaled to {@code scale}, or -1 for a value of a larger scale, which would round.
     */
    private static int rescaledDigits(@Nullable LogicalPlan input, BoundExpression value, int scale) {
        final int digits = of(input, value);
        final int valueScale = scaleOf(value.getDataType());
        return digits == UNKNOWN || valueScale > scale ? UNKNOWN : digits - valueScale + scale;
    }

    /**
     * The digits of a negation or an absolute value: those of its operand, which the result's type holds at the
     * operand's scale.
     */
    private static int signDigits(@Nullable LogicalPlan input, FunctionExpression call) {
        if (call.getArgumentCount() != 1) {
            return UNKNOWN;
        }
        final BoundExpression operand = call.argumentAt(0);
        final int digits = of(input, operand);
        final int type = call.getDataType();
        return digits != UNKNOWN && scaleOf(operand.getDataType()) == ColumnType.getDecimalScale(type)
                && digits <= ColumnType.getDecimalPrecision(type) ? digits : UNKNOWN;
    }

    private static int scaleOf(int type) {
        return ColumnType.isDecimal(type) ? ColumnType.getDecimalScale(type) : 0;
    }

    private static int typeDigits(int type) {
        if (ColumnType.isDecimal(type)) {
            return ColumnType.getDecimalPrecision(type);
        }
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.NULL -> 0;
            case ColumnType.BYTE -> 3;
            case ColumnType.SHORT -> 5;
            case ColumnType.INT -> 10;
            case ColumnType.LONG -> 19;
            default -> UNKNOWN;
        };
    }
}
