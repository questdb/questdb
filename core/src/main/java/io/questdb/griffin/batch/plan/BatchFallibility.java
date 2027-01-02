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

package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.DecimalDigits;
import io.questdb.griffin.batch.FixedBits;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.PolicyTextFunctionFactory;
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.griffin.engine.functions.TemporalTextFunctionFactory;
import io.questdb.griffin.engine.functions.bool.EagerAndFunctionFactory;
import io.questdb.griffin.engine.functions.bool.GuardedFilterFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndFunctionFactory;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BottomUpPlanVisitor;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

/**
 * Which expressions and plans can raise an error over the rows they read, as the kernels of the batch engine evaluate
 * them: the planners let drivers evaluate in any order what cannot, and keep the order of a serial execution, which
 * decides the error to raise, where something can.
 */
public final class BatchFallibility {
    private static final BottomUpPlanVisitor DERIVE_VALUE_FACTS = plan -> {
        if (plan instanceof AggregatePlan aggregate && !aggregate.hasValueDigits()) {
            for (int i = 0, n = aggregate.getOutput().getColumnCount(); i < n; i++) {
                aggregate.addValueDigits(DecimalDigits.ofOutput(aggregate, i));
            }
        } else if (plan instanceof ProjectPlan project && !project.hasValueFacts()) {
            final LogicalPlan input = project.getChild();
            final ObjList<BoundExpression> expressions = project.getExpressions();
            for (int i = 0, n = expressions.size(); i < n; i++) {
                final BoundExpression value = expressions.getQuick(i);
                project.setValueFacts(i, DecimalDigits.of(input, value), canFail(input, value));
            }
        }
        return true;
    };

    private BatchFallibility() {
    }

    /**
     * Whether a row of {@code value}, an expression over the output of {@code input} that an aggregate reads in its own
     * type, can fail, as the batch compile declares it: a call that the routing table declares fallible, see
     * {@link #canCallFail}, a computed value of a type whose conversions can fail, see
     * {@link #convertsWithoutFailure}, or an operand of such a type that the call converts, a column
     * that can hold a failed value, and an operand of another kind; decimal arithmetic or a choice of decimals that has
     * room for the digits of its operands' values fails only where an operand does, see {@link DecimalDigits#isExact}. A
     * column that a table scan or a table function produces holds no error, one that a projection computes holds
     * the errors of its expression, and an aggregate, a window or an UNNEST computes the values of other columns, of
     * which a value that fails is an error of its cell, which the aggregate raises when it reads it.
     */
    public static boolean canFail(LogicalPlan input, BoundExpression value) {
        return switch (value) {
            case ConstantExpression _, BindVariableExpression _, TypeExpression _ -> false;
            case ColumnExpression column -> column.isCast() || canColumnFail(input, column.getColumnId());
            // the value of a scalar sub-query loads before any row, unless it waits for WAL progress
            case CursorExpression operand ->
                    !PlanRules.isScalarValue(operand) || SqlExecutionRequirements.requiresLiveWalProgress(operand);
            // decimal arithmetic or a choice of decimals whose result has room for its operands' digits reads each operand
            // as a decimal of its own scale or rescales it without overflow, see DecimalDigits, and fails only where an
            // operand does
            case FunctionExpression call when DecimalDigits.isExact(input, call) -> {
                boolean canFail = false;
                for (int i = 0, n = call.getArgumentCount(); i < n && !canFail; i++) {
                    canFail = canFail(input, call.argumentAt(i));
                }
                yield canFail;
            }
            case FunctionExpression call -> {
                boolean canFail = canCallFail(call) || !convertsWithoutFailure(call.getDataType());
                for (int i = 0, n = call.getArgumentCount(); i < n && !canFail; i++) {
                    final BoundExpression operand = call.argumentAt(i);
                    if (PlanRules.readsCursorOnce(call, operand)) {
                        canFail = SqlExecutionRequirements.requiresLiveWalProgress(operand);
                        continue;
                    }
                    // a constant operand still fails when its implicit conversion to the parameter type fails
                    // (e.g. k + 'z'::CHAR), so check Fallibility.isArgumentInfallible when CONSTANT is set
                    canFail = !readsWithoutConversion(call, i)
                            && !convertsWithoutFailure(operand.getDataType())
                            && ((operand.getFunctionFlags() & BoundExpression.CONSTANT) == 0
                            || !Fallibility.isArgumentInfallible(call, i))
                            || canFail(input, operand);
                }
                yield canFail;
            }
            default -> true;
        };
    }

    /**
     * Derives the facts of the values each projection and each aggregate of {@code root} computes, see
     * {@link ProjectPlan#setValueFacts} and {@link AggregatePlan#addValueDigits}, which a read of a computed column then
     * takes from the plan that computes it: following the column through the expressions of
     * the plans below, a nest of plans that each read a computed column more than once would cost a number of
     * visits exponential in its depth. The inputs of a plan derive theirs before it, so that the derivation visits each
     * expression once. The executions of a plan share its nodes, so nothing derives a fact later.
     */
    static void deriveValueFacts(LogicalPlan root) {
        root.walkBottomUp(DERIVE_VALUE_FACTS);
    }

    /**
     * Whether column {@code id} of the output of {@code input} can hold a failed value, see {@link #canFail}, as the plan
     * that owns it computes it, see {@link LogicalPlans#columnOwner}: one that a table scan or a table function produces
     * holds none, one that a projection computes holds the errors of its expression, a key of an aggregate holds none, as
     * the aggregate raises the errors of the keys it reads, and its result holds the errors of a group that fails to
     * finish, see {@link BatchAggregateCompiler#canFinishFail}; one of any other plan can.
     */
    private static boolean canColumnFail(LogicalPlan input, int id) {
        final LogicalPlan owner = LogicalPlans.columnOwner(input, id);
        final int index = owner.getOutput().getColumnIndexById(id);
        return switch (owner) {
            case ProjectPlan project -> index < 0 || (project.hasValueFacts() ? project.canValueFail(index)
                    : canFail(project.getChild(), project.getExpressions().getQuick(index)));
            case ScanPlan _, FunctionSourcePlan _ -> false;
            // the output of a GROUP BY is its keys and then its aggregates
            case AggregatePlan aggregate when !aggregate.hasGroupingSets() -> {
                final int keyCount = aggregate.getGroupingExpressions().size();
                assert aggregate.getOutput().getColumnCount() == keyCount + aggregate.getAggregates().size();
                yield index < 0 || index >= keyCount && BatchAggregateCompiler.canFinishFail(aggregate.getAggregates().getQuick(index - keyCount),
                        aggregate.getChild());
            }
            case WindowJoinPlan wj -> canWindowJoinColumnFail(wj, id);
            default -> true;
        };
    }

    private static boolean canWindowJoinColumnFail(WindowJoinPlan wj, int id) {
        if (wj.getMaster().getOutput().getColumnIndexById(id) >= 0) {
            return canColumnFail(wj.getMaster(), id);
        }
        final ObjList<WindowJoinStep> steps = wj.getSteps();
        for (int i = 0, n = steps.size(); i < n; i++) {
            final WindowJoinStep step = steps.getQuick(i);
            if (step.getSlave().getOutput().getColumnIndexById(id) >= 0) {
                return canColumnFail(step.getSlave(), id);
            }
            final IntList aggIds = step.getAggregateColumnIds();
            final int aggIdx = aggIds.indexOf(id, 0, aggIds.size());
            if (aggIdx >= 0) {
                return BatchAggregateCompiler.canFinishFail(step.getAggregates().getQuick(aggIdx), step.getSlave());
            }
        }
        return true;
    }

    /**
     * Whether {@code call} reads its operand {@code index} as it is: in the type its overload declares, as a decimal of
     * its own width and scale where the overload declares any decimal, or as text, the declared type, when the operand
     * is text or a SYMBOL, whose text reads as it is. An operand of a variadic or an array argument reads in a type the
     * overload does not declare at the position, which this reads as a conversion.
     */
    public static boolean readsWithoutConversion(FunctionExpression call, int index) {
        if (index >= call.getOverload().getSigArgCount()) {
            return false;
        }
        final int declared = call.getOverload().getArgTypeWithFlags(index);
        if (FunctionFactoryDescriptor.isArray(declared)) {
            return false;
        }
        final int target = FunctionFactoryDescriptor.toTypeTag(declared);
        final int type = call.argumentAt(index).getDataType();
        return target == type || target == ColumnType.DECIMAL && ColumnType.isDecimal(type)
                || ColumnType.isVarcharOrString(target) && (ColumnType.isVarcharOrString(type) || ColumnType.isSymbol(type));
    }

    /**
     * Whether a value of {@code type} reads as every type the table converts it to without failing: a primitive other
     * than a CHAR, which reads as a digit, a DATE and a microsecond timestamp, which can overflow nanoseconds. Text
     * parses, and the readers of the other value classes convert by their own rules, which this reads as fallible.
     */
    public static boolean convertsWithoutFailure(int type) {
        return FixedBits.isPrimitive(type) && type != ColumnType.CHAR && type != ColumnType.DATE && !ColumnType.isTimestampMicro(type);
    }

    /**
     * Whether {@code call} is an exact decimal arithmetic/cast/choice call whose result precision
     * and scale can hold every operand value without rounding or overflow.
     */
    public static boolean isExactDecimal(FunctionExpression call) {
        return DecimalDigits.isExact(call);
    }

    /**
     * Whether a row of {@code call} itself can raise an error, which forbids evaluating it ahead of its consumer; its
     * operands declare their own.
     */
    public static boolean canCallFail(FunctionExpression call) {
        return switch (call.getOverload().getImplementation()) {
            case HostFunctionFactory extension -> !extension.canReadAhead();
            // a draw in a range or at a rate that the arguments set divides by them
            case RndFunctionFactory _ -> call.getArgumentCount() > 0 && FixedBits.isPrimitive(call.getDataType());
            // the call's own function computes the value, as legacy's does
            case RecordFreeFunctionFactory _ -> true;
            case TemporalTextFunctionFactory factory -> factory.isFallible(call.getArguments());
            // EagerAndFunctionFactory only appears inside guarded_filter guards (instantiated as a Function)
            case PolicyTextFunctionFactory _, EagerAndFunctionFactory _, GuardedFilterFunctionFactory _ -> false;
            default -> {
                // a call that no kernel computes, such as a cursor argument, the function of the call that reads it
                // computes, which can fail
                final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
                yield operation == null || canCallFail(call, operation);
            }
        };
    }

    private static boolean canCallFail(FunctionExpression call, ScalarLowering.Operation operation) {
        return switch (operation) {
            case ARRAY_ADD, ARRAY_BUILD, ARRAY_CUM_SUM, ARRAY_DIM_LENGTH, ARRAY_DIV,
                 ARRAY_DOT_PRODUCT, ARRAY_ELEMENTWISE, ARRAY_FLATTEN, ARRAY_INSERTION_POINT, ARRAY_LITERAL,
                 ARRAY_MATMUL, ARRAY_MUL, ARRAY_NEG, ARRAY_POSITION, ARRAY_REVERSE, ARRAY_ROUND, ARRAY_SHIFT,
                 ARRAY_SORT, ARRAY_SUB, ARRAY_SUBSCRIPT, ARRAY_TRANSPOSE, BAR,
                 CANCEL_QUERY, CEIL_DECIMAL, DATEADD_WITH_TIMEZONE, DIV_DECIMAL, EQ_SYMBOL_TIMESTAMP,
                 FLOOR_DECIMAL, FROM_BASE64, GEO_DISTANCE_METERS, GEO_WITHIN_RADIUS_LATLON, L2PRICE_ARRAY,
                 LATERAL_LIMIT, LPAD, REGEXP_REPLACE, REM_DECIMAL, REPLACE, ROUND_DECIMAL,
                 ROUND_DOWN_DECIMAL, ROUND_HALF_EVEN_DECIMAL, ROUND_UP_DECIMAL, RPAD, SIGN_DECIMAL,
                 STRING_ARRAY_SUBSCRIPT, TIMESTAMP_SEQUENCE -> true;
            // a sum, a difference or a product overflows only where its result has no room for its operands' digits, and
            // a negation or an absolute value of a decimal, whose range is symmetric, never
            case ABS_DECIMAL, ADD_DECIMAL, MUL_DECIMAL, NEG_DECIMAL, SUB_DECIMAL -> !DecimalDigits.isExact(call);
            case CAST -> isCastFallible(call);
            // two decimals compare at the larger scale, where an operand that has no room is past the other one, see
            // Decimal256#compareTo, so a comparison never fails
            case EQ_DECIMAL, LT_DECIMAL -> false;
            case ADD_TIMESTAMP_LONG, SUB_TIMESTAMP_LONG -> hasMixedTimestampPrecision(call, 0, call.getArgumentCount());
            case BASE64 -> call.getArgumentCount() < 2
                    || !(call.argumentAt(1) instanceof ConstantExpression c && !c.isNull()
                    && BatchRuntime.isIntegral(c.getDataType()) && c.getLongValue() >= 1);
            case CONCAT -> canConcatFail(call);
            case DATEADD -> !(call.argumentAt(0) instanceof ConstantExpression);
            case DATEDIFF -> call.getArgumentCount() >= 3 && hasMixedTimestampPrecision(call, 1, 3);
            case DATE_TRUNC, EXTRACT, TIMESTAMP_CEIL, TIMESTAMP_FLOOR ->
                    call.getArgumentCount() < 1 || !(call.argumentAt(0) instanceof ConstantExpression);
            case TIMESTAMP_FLOOR_FROM -> call.getArgumentCount() < 3
                    || !(call.argumentAt(0) instanceof ConstantExpression)
                    || !(call.argumentAt(2) instanceof ConstantExpression)
                    || hasMixedTimestampPrecision(call, 1, 3)
                    || ColumnType.isSymbolOrStringOrVarchar(call.argumentAt(2).getDataType());
            case TIMESTAMP_FLOOR_OFFSET, TIMESTAMP_FLOOR_OFFSET_UTC -> call.getArgumentCount() < 5
                    || !(call.argumentAt(0) instanceof ConstantExpression)
                    || !(call.argumentAt(2) instanceof ConstantExpression)
                    || !(call.argumentAt(3) instanceof ConstantExpression)
                    || !(call.argumentAt(4) instanceof ConstantExpression)
                    || hasMixedTimestampPrecision(call, 1, 3)
                    || ColumnType.isSymbolOrStringOrVarchar(call.argumentAt(2).getDataType());
            case EQ_IPV4, LT_IPV4 -> hasNonConstantTextArg(call);
            case BITWISE_AND_IPV4, BITWISE_OR_IPV4, IPV4_MINUS_IPV4 -> hasTextArg(call);
            case NULLIF -> hasMixedTimestampPrecision(call, 0, call.getArgumentCount())
                    || (call.getDataType() == ColumnType.IPv4 && hasTextArg(call));
            // mixed microsecond/DATE and nanosecond timestamp operands widen to nanoseconds and can overflow
            case BETWEEN, CASE, COALESCE, CURSOR_EQ, CURSOR_GT, CURSOR_LT, EQ_TIMESTAMP, LT_TIMESTAMP, SWITCH ->
                    hasMixedTimestampPrecision(call, 0, call.getArgumentCount());
            case EQ_GEOHASH_STR, EQ_INT_STR, EQ_LONG256_STR, ILIKE, LIKE, TO_TIMEZONE, TO_UTC ->
                    call.getArgumentCount() < 2 || !(call.argumentAt(1) instanceof ConstantExpression);
            case GLOB -> call.getArgumentCount() < 2
                    || !(call.argumentAt(1) instanceof ConstantExpression c && !c.isNull());
            // a decimal of another scale rescales to the scale of the result, which can overflow its precision
            case GREATEST, LEAST -> ColumnType.isDecimal(call.getDataType()) && hasRescaledArgument(call)
                    || hasMixedTimestampPrecision(call, 0, call.getArgumentCount());
            case IN_LONG, IN_DOUBLE, IN_LONG256 -> hasNonConstantArgFrom(call, 1) && hasTextArgFrom(call, 1);
            case IN_TIMESTAMP, IN_TIMESTAMP_INTERVAL -> call.getArgumentCount() > 2
                    || call.getArgumentCount() == 2 && (!ColumnType.isInterval(call.argumentAt(1).getDataType())
                    || hasMixedTimestampPrecision(call, 0, 2));
            case INTERVAL -> !isFixed(call.argumentAt(0)) || !isFixed(call.argumentAt(1));
            case IPV4_CONTAINED_BY, IPV4_CONTAINED_BY_OR_EQUAL ->
                    call.getArgumentCount() < 2 || !(call.argumentAt(1) instanceof ConstantExpression);
            case IPV4_CONTAINS, IPV4_CONTAINS_OR_EQUAL ->
                    call.getArgumentCount() < 1 || !(call.argumentAt(0) instanceof ConstantExpression);
            case MAKE_GEOHASH -> call.getArgumentCount() < 3 || !(call.argumentAt(2) instanceof ConstantExpression);
            case MATCH, NOT_MATCH -> call.getArgumentCount() < 2 || call.argumentAt(1).getDataType() != ColumnType.CHAR;
            case SPLIT_PART -> call.getArgumentCount() < 3
                    || !(call.argumentAt(2) instanceof ConstantExpression c
                    && (c.isNull() || BatchRuntime.isIntegral(c.getDataType()) && c.getLongValue() != 0));
            case SUBSTRING -> call.getArgumentCount() >= 3
                    && !(call.argumentAt(2) instanceof ConstantExpression c && !c.isNull()
                    && BatchRuntime.isIntegral(c.getDataType()) && c.getLongValue() >= 0);
            case TO_DATE, TO_STR, TO_TIMESTAMP ->
                    call.getArgumentCount() >= 2 && !(call.argumentAt(1) instanceof ConstantExpression);
            case WITHIN_GEOHASH -> hasNonConstantArgFrom(call, 1);
            case ABS_DOUBLE, ABS_INT, ABS_LONG, ABS_SHORT, ACOS, ADD_DOUBLE, ADD_FLOAT, ADD_INT, ADD_LONG, ADD_LONG256,
                 AND, ARRAY_AVG, ARRAY_COUNT, ARRAY_EQ, ARRAY_MAX, ARRAY_MIN,
                 ARRAY_SCALAR_DOT_PRODUCT, ARRAY_STDDEV_POP, ARRAY_STDDEV_SAMP, ARRAY_SUM, ASIN, ATAN,
                 ATAN2, BETWEEN_DECIMAL, BITWISE_AND_INT, BITWISE_AND_LONG, BITWISE_NOT_INT,
                 BITWISE_NOT_IPV4, BITWISE_NOT_LONG, BITWISE_OR_INT, BITWISE_OR_LONG, BITWISE_XOR_INT,
                 BITWISE_XOR_LONG, CEIL_DOUBLE, CEIL_FLOAT, COS, COT, CURRENT_USER,
                 DAY, DAYS_IN_MONTH, DAY_OF_WEEK, DAY_OF_WEEK_SUNDAY_FIRST,
                 DEGREES, DIV_DOUBLE, DIV_FLOAT, DIV_INT, DIV_LONG, DUMP_MEMORY_USAGE, DUMP_THREAD_STACKS, EQ_BINARY,
                 EQ_BOOLEAN, EQ_BOOLEAN_CHAR, EQ_BYTE, EQ_CANONICAL_DOUBLE_KEY, EQ_CHAR, EQ_DATE, EQ_DOUBLE,
                 EQ_DOUBLE_KEY, EQ_GEOHASH,
                 EQ_INT,
                 EQ_INTERVAL, EQ_LONG, EQ_LONG128, EQ_LONG256, EQ_LONG_CHAR,
                 EQ_SHORT, EQ_STR, EQ_STR_CHAR, EQ_SYMBOL, EQ_SYMBOL_CHAR, EQ_SYMBOL_LONG, EQ_SYMBOL_STR,
                 EQ_TIMESTAMP_KEY, EQ_UUID, EQ_UUID_STR, EQ_VARCHAR, EQ_VARCHAR_STR, EXP, FLOOR_DOUBLE,
                 FLOOR_FLOAT,
                 FLUSH_QUERY_CACHE, FOLDED, HOUR, INTERVAL_END, INTERVAL_START, INT_ARRAY_DEREFERENCE,
                 INT_INTERVAL, INT_PLUS_IPV4, IN_CHAR, IN_IPV4, IN_STR, IN_SYMBOL,
                 IN_SYMBOL_CURSOR,
                 IN_UUID, IN_VARCHAR, IN_VARCHAR_ARRAY,
                 IPV4_MINUS_INT, IPV4_PLUS_INT, IS_END_OF_MONTH, IS_LEAP_YEAR,
                 JSON_EXTRACT, L2PRICE, LEFT, LENGTH_BINARY, LENGTH_BYTES, LENGTH_STR, LENGTH_SYMBOL, LENGTH_VARCHAR,
                 LN, LOG, LOWER, LTRIM, LT_CHAR, LT_DATE, LT_DOUBLE, LT_INT, LT_LONG, LT_LONG256,
                 LT_STR, LT_STR_VARCHAR, LT_VARCHAR, LT_VARCHAR_STR, MD5, MICROS,
                 MID_PRICE, MILLIS, MINUTE, MONTH, MUL_DOUBLE, MUL_FLOAT, MUL_INT, MUL_LONG, NANOS, NEG_BYTE,
                 NEG_DOUBLE, NEG_FLOAT, NEG_INT, NEG_LONG, NEG_SHORT, NETMASK, NOT, NOT_EQ_ALL,
                 NOW, OR, PG_POSTMASTER_START_TIME, PIVOT_SNAP, POSITION, POWER, QUOTE_IDENT, RADIANS, RECORD_FIELD,
                 RELOAD_CONFIG, REM_DOUBLE, REM_FLOAT, REM_INT, REM_LONG, RIGHT, ROUND_DOUBLE,
                 ROUND_DOUBLE_ZERO_SCALE, ROUND_DOWN_DOUBLE, ROUND_HALF_EVEN_DOUBLE, ROUND_UP_DOUBLE, RTRIM,
                 SECOND, SESSION_USER, SHA1, SHA256, SIGN_BYTE, SIGN_DOUBLE, SIGN_FLOAT, SIGN_INT, SIGN_LONG,
                 SIGN_SHORT, SIN, SIZE_PRETTY, SPREAD, SPREAD_BPS, SQRT, STARTS_WITH, STRPOS,
                 SUB_DOUBLE, SUB_FLOAT, SUB_INT, SUB_LONG, SYSDATE, SYSTIMESTAMP,
                 SYSTIMESTAMP_NS, TAN, TIMESTAMP_SHUFFLE, TODAY, TOMORROW, TO_CHAR_BINARY,
                 TO_LONG128, TO_LONG256, TO_PG_DATE, TO_UUID, TRIM,
                 TXID_CURRENT, UPPER, WEEK_OF_YEAR, WEIGHTED_MID_PRICE, WITHIN_BOX, WITHIN_RADIUS, YEAR,
                 YESTERDAY -> false;
        };
    }

    private static boolean canConcatFail(FunctionExpression call) {
        long maxLen = 0;
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression arg = call.argumentAt(i);
            if (arg instanceof ConstantExpression constant) {
                final CharSequence text = constant.getText();
                maxLen += text != null ? text.length() : 64;
            } else if (isBoundedConcatArg(arg)) {
                maxLen += 128;
            } else {
                return true;
            }
            if (maxLen > 1_000_000) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasNonConstantArgFrom(FunctionExpression call, int from) {
        for (int i = from, n = call.getArgumentCount(); i < n; i++) {
            if (!(call.argumentAt(i) instanceof ConstantExpression)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasNonConstantTextArg(FunctionExpression call) {
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression arg = call.argumentAt(i);
            if (ColumnType.isSymbolOrStringOrVarchar(arg.getDataType()) && !(arg instanceof ConstantExpression)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasTextArg(FunctionExpression call) {
        return hasTextArgFrom(call, 0);
    }

    private static boolean hasTextArgFrom(FunctionExpression call, int from) {
        for (int i = from, n = call.getArgumentCount(); i < n; i++) {
            if (ColumnType.isSymbolOrStringOrVarchar(call.argumentAt(i).getDataType())) {
                return true;
            }
        }
        return false;
    }

    private static boolean isBoundedConcatArg(BoundExpression arg) {
        if (isBoundedConcatType(arg.getDataType())) {
            return true;
        }
        return arg instanceof FunctionExpression cast
                && cast.getOverload().getScalarLowering() == ScalarLowering.Operation.CAST
                && cast.getArgumentCount() == 1
                && isBoundedConcatType(cast.argumentAt(0).getDataType());
    }

    private static boolean isBoundedConcatType(int type) {
        return FixedBits.isPrimitive(type)
                || type == ColumnType.NULL
                || type == ColumnType.IPv4
                || type == ColumnType.UUID
                || type == ColumnType.LONG256
                || ColumnType.isDecimal(type);
    }

    static boolean hasMixedTimestampPrecision(FunctionExpression call, int from, int to) {
        boolean hasNano = ColumnType.isTimestampNano(call.getDataType());
        boolean hasCoarse = false;
        for (int i = from, n = Math.min(to, call.getArgumentCount()); i < n; i++) {
            final BoundExpression arg = call.argumentAt(i);
            int type = arg.getDataType();
            if (arg instanceof CursorExpression cursor && type == ColumnType.CURSOR) {
                final OutputSchema cursorOutput = cursor.getCursorOutput();
                type = cursorOutput != null && cursorOutput.getColumnCount() > 0 ? cursorOutput.getColumnType(0) : ColumnType.UNDEFINED;
            } else if (ColumnType.isInterval(type)) {
                type = IntervalUtils.getTimestampTypeByIntervalType(type);
            }
            if (ColumnType.isTimestampNano(type)) {
                hasNano = true;
            } else if (ColumnType.isTimestampMicro(type) || type == ColumnType.DATE) {
                hasCoarse = true;
            }
            if (hasNano && hasCoarse) {
                return true;
            }
        }
        return false;
    }

    private static boolean isCastFallible(FunctionExpression call) {
        final int target = call.getDataType();
        if (ColumnType.isDecimal(target)) {
            return !DecimalDigits.isExact(call);
        }
        if (call.getArgumentCount() == 0) {
            return true;
        }
        final int declared = call.getOverload().getArgTypeWithFlags(0);
        final int source = call.argumentAt(0).getDataType();
        if (ColumnType.isDecimal(call.getOverload().getArgType(0)) || ColumnType.isDecimal(source)
                || FunctionFactoryDescriptor.isArray(declared) || ColumnType.isArray(source)) {
            return true;
        }
        if (ColumnType.isTimestampNano(target) && (ColumnType.isTimestampMicro(source) || source == ColumnType.DATE)) {
            return true;
        }
        if (source == ColumnType.CHAR && target != ColumnType.CHAR && !ColumnType.isSymbolOrStringOrVarchar(target)) {
            return true;
        }
        return ColumnType.isInterval(target) && ColumnType.isInterval(source)
                && ColumnType.isTimestampNano(IntervalUtils.getTimestampTypeByIntervalType(target))
                && ColumnType.isTimestampMicro(IntervalUtils.getTimestampTypeByIntervalType(source));
    }

    private static boolean hasRescaledArgument(FunctionExpression call) {
        final int scale = ColumnType.getDecimalScale(call.getDataType());
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            if (ColumnType.getDecimalScale(call.argumentAt(i).getDataType()) != scale) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether an execution gives {@code expr} one value for all rows.
     */
    static boolean isFixed(BoundExpression expr) {
        return (expr.getFunctionFlags() & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0;
    }
}
