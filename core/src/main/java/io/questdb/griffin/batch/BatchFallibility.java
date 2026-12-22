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
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BottomUpPlanVisitor;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

/**
 * Which expressions and plans can raise an error over the rows they read, as the kernels of the batch engine evaluate
 * them: the planners let drivers evaluate in any order what cannot, and keep the order of a serial execution, which
 * decides the error to raise, where something can.
 */
final class BatchFallibility {
    private static final BottomUpPlanVisitor DERIVE_VALUE_FACTS = plan -> {
        if (plan instanceof ProjectPlan project && !project.hasValueFacts()) {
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
    static boolean canFail(LogicalPlan input, BoundExpression value) {
        return switch (value) {
            case ConstantExpression _, BindVariableExpression _, TypeExpression _ -> false;
            case ColumnExpression column -> column.isCast() || canColumnFail(input, column.getColumnId());
            // the value of a scalar sub-query loads before any row, unless it waits for WAL progress
            case CursorExpression operand -> !PlanRules.isScalarValue(operand) || SqlExecutionRequirements.requiresLiveWalProgress(operand);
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
                final boolean comparesScalars = PlanRules.comparesScalars(call);
                for (int i = 0, n = call.getArgumentCount(); i < n && !canFail; i++) {
                    final BoundExpression operand = call.argumentAt(i);
                    if (comparesScalars && operand.getDataType() == ColumnType.CURSOR && operand instanceof CursorExpression) {
                        canFail = SqlExecutionRequirements.requiresLiveWalProgress(operand);
                        continue;
                    }
                    // a constant operand converts to the same value, or fails with the same error, at every row, so that no
                    // order of the rows decides its error
                    canFail = (operand.getFunctionFlags() & BoundExpression.CONSTANT) == 0 && !readsWithoutConversion(call, i)
                            && !convertsWithoutFailure(operand.getDataType()) || canFail(input, operand);
                }
                yield canFail;
            }
            default -> true;
        };
    }

    /**
     * Whether evaluating {@code stage} over the rows of its input can raise an error, whose order a serial execution
     * decides, see {@link #canFail}: a scan's residual filter, a filter's predicate, an expression of a projection, a key
     * of a sort that reads a column that can hold a failed value, or a key or an argument of an aggregate, see
     * {@link BatchAggregatePlanner#computesArgumentsInAnyOrder}. A LIMIT evaluates its bounds once, before any row, and a DISTINCT compares
     * the columns of its rows; any other plan counts as one that can.
     */
    static boolean canFailOverRows(LogicalPlan stage) {
        return switch (stage) {
            case ScanPlan scan -> scan.getResidual() != null && canFail(scan, scan.getResidual());
            case FilterPlan filter -> canFail(filter.getChild(), filter.getPredicate());
            case ProjectPlan project -> {
                final ObjList<BoundExpression> expressions = project.getExpressions();
                boolean canFail = false;
                for (int i = 0, n = expressions.size(); i < n && !canFail; i++) {
                    canFail = canFail(project.getChild(), expressions.getQuick(i));
                }
                yield canFail;
            }
            case SortPlan sort -> {
                final IntList keys = sort.getColumnIds();
                boolean canFail = false;
                for (int i = 0, n = keys.size(); i < n && !canFail; i++) {
                    canFail = canColumnFail(sort.getChild(), keys.getQuick(i));
                }
                yield canFail;
            }
            case AggregatePlan aggregate -> !BatchAggregatePlanner.computesArgumentsInAnyOrder(aggregate);
            case DistinctPlan _, LimitPlan _ -> false;
            default -> true;
        };
    }

    /**
     * Derives the facts of the values each projection of {@code root} computes, see {@link ProjectPlan#setValueFacts},
     * which a read of a computed column then takes from its projection: following the column through the expressions of
     * the projections below, a nest of projections that each read a computed column more than once would cost a number of
     * visits exponential in its depth. The inputs of a plan derive theirs before it, so that the derivation visits each
     * expression once. The executions of a plan share its projections, so nothing derives a fact later.
     */
    static void deriveValueFacts(LogicalPlan root) {
        root.walkBottomUp(DERIVE_VALUE_FACTS);
    }

    /**
     * Whether column {@code id} of the output of {@code input} can hold a failed value, see {@link #canFail}, followed
     * down to the plan that computes it as {@link LogicalPlans#columnSource} follows it, except that a cast, which
     * {@code columnSource} passes on, computes the column: one that a table scan or a
     * table function produces holds none, one that a projection computes holds the errors of its expression, a key of
     * an aggregate holds none, as the aggregate raises the errors of the keys it reads, and its result holds the errors
     * of a group that fails to finish, see {@link BatchAggregateCompiler#canFinishFail}; one of any other plan can.
     */
    private static boolean canColumnFail(LogicalPlan input, int id) {
        LogicalPlan plan = input;
        while (true) {
            switch (plan) {
                case ProjectPlan project -> {
                    final int index = project.getOutput().getColumnIndexById(id);
                    if (index < 0) {
                        return true;
                    }
                    final BoundExpression expression = project.getExpressions().getQuick(index);
                    if (!(expression instanceof ColumnExpression column) || column.isCast()) {
                        return project.hasValueFacts() ? project.canValueFail(index) : canFail(project.getChild(), expression);
                    }
                    id = column.getColumnId();
                    plan = project.getChild();
                }
                case FilterPlan _, SortPlan _ -> plan = plan.inputAt(0);
                case GuardedReadPlan read -> plan = read.getOpen();
                case JoinPlan join -> {
                    final int source = LogicalPlans.findJoinColumnSource(join, id);
                    if (source < 0 || join.getInputs().getQuick(source).getUnnest() != null) {
                        return true;
                    }
                    plan = join.getInputs().getQuick(source).getInput();
                }
                case ScanPlan _, FunctionSourcePlan _ -> {
                    return false;
                }
                // the output of a GROUP BY is its keys and then its aggregates
                case AggregatePlan aggregate when !aggregate.hasGroupingSets() -> {
                    final int index = aggregate.getOutput().getColumnIndexById(id);
                    final int keyCount = aggregate.getGroupingExpressions().size();
                    assert aggregate.getOutput().getColumnCount() == keyCount + aggregate.getAggregates().size();
                    return index < 0 || index >= keyCount && BatchAggregateCompiler.canFinishFail(aggregate.getAggregates().getQuick(index - keyCount),
                            aggregate.getChild());
                }
                default -> {
                    return true;
                }
            }
        }
    }

    /**
     * Whether {@code call} reads its operand {@code index} as it is: in the type its overload declares, as a decimal of
     * its own width and scale where the overload declares any decimal, or as text, the declared type, when the operand
     * is text or a SYMBOL, whose text reads as it is. An operand of a variadic or an array argument reads in a type the
     * overload does not declare at the position, which this reads as a conversion.
     */
    private static boolean readsWithoutConversion(FunctionExpression call, int index) {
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
    static boolean convertsWithoutFailure(int type) {
        return FixedBits.isPrimitive(type) && type != ColumnType.CHAR && type != ColumnType.DATE && !ColumnType.isTimestampMicro(type);
    }

    /**
     * Whether a row of {@code call} itself can raise an error, which forbids evaluating it ahead of its consumer; its
     * operands declare their own.
     */
    static boolean canCallFail(FunctionExpression call) {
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
                 ARRAY_DOT_PRODUCT, ARRAY_ELEMENTWISE, ARRAY_FLATTEN, ARRAY_LITERAL, ARRAY_MATMUL, ARRAY_MUL, ARRAY_NEG,
                 ARRAY_REVERSE, ARRAY_ROUND, ARRAY_SHIFT, ARRAY_SORT, ARRAY_SUB, ARRAY_SUBSCRIPT, ARRAY_TRANSPOSE,
                 CANCEL_QUERY, CEIL_DECIMAL, DATEADD_WITH_TIMEZONE, DIV_DECIMAL, EQ_SYMBOL_TIMESTAMP,
                 FLOOR_DECIMAL, FROM_BASE64, GEO_DISTANCE_METERS, GEO_WITHIN_RADIUS_LATLON, L2PRICE_ARRAY,
                 LATERAL_LIMIT, REGEXP_REPLACE, REM_DECIMAL, ROUND_DECIMAL,
                 ROUND_DOWN_DECIMAL, ROUND_HALF_EVEN_DECIMAL, ROUND_UP_DECIMAL, SIGN_DECIMAL, STRING_ARRAY_SUBSCRIPT -> true;
            // a sum, a difference or a product overflows only where its result has no room for its operands' digits, and
            // a negation or an absolute value of a decimal, whose range is symmetric, never
            case ABS_DECIMAL, ADD_DECIMAL, MUL_DECIMAL, NEG_DECIMAL, SUB_DECIMAL -> !DecimalDigits.isExact(call);
            // a cast to a decimal fails only where its value has no room in the decimal, see DecimalDigits
            case CAST -> ColumnType.isDecimal(call.getDataType()) ? !DecimalDigits.isExact(call)
                    : ColumnType.isDecimal(call.getOverload().getArgType(0)) || FunctionFactoryDescriptor.isArray(call.getOverload().getArgTypeWithFlags(0));
            // two decimals compare at the larger scale, where an operand that has no room is past the other one, see
            // Decimal256#compareTo, so a comparison never fails
            case EQ_DECIMAL, LT_DECIMAL -> false;
            case DATEADD -> !(call.argumentAt(0) instanceof ConstantExpression);
            // a decimal of another scale rescales to the scale of the result, which can overflow its precision
            case GREATEST, LEAST -> ColumnType.isDecimal(call.getDataType()) && hasRescaledArgument(call);
            case IN_SYMBOL_CURSOR -> call.argumentAt(1).getDataType() != ColumnType.NULL;
            case IN_TIMESTAMP, IN_TIMESTAMP_INTERVAL -> call.getArgumentCount() > 2
                    || call.getArgumentCount() == 2 && !ColumnType.isInterval(call.argumentAt(1).getDataType());
            case INTERVAL -> !isFixed(call.argumentAt(0)) || !isFixed(call.argumentAt(1));
            case ABS_DOUBLE, ABS_INT, ABS_LONG, ABS_SHORT, ACOS, ADD_DOUBLE, ADD_FLOAT, ADD_INT, ADD_LONG, ADD_LONG256,
                 ADD_TIMESTAMP_LONG, AND, ARRAY_AVG, ARRAY_COUNT, ARRAY_EQ, ARRAY_INSERTION_POINT, ARRAY_MAX, ARRAY_MIN,
                 ARRAY_POSITION, ARRAY_SCALAR_DOT_PRODUCT, ARRAY_STDDEV_POP, ARRAY_STDDEV_SAMP, ARRAY_SUM, ASIN, ATAN,
                 ATAN2, BAR, BASE64, BETWEEN, BETWEEN_DECIMAL, BITWISE_AND_INT, BITWISE_AND_IPV4, BITWISE_AND_LONG, BITWISE_NOT_INT,
                 BITWISE_NOT_IPV4, BITWISE_NOT_LONG, BITWISE_OR_INT, BITWISE_OR_IPV4, BITWISE_OR_LONG, BITWISE_XOR_INT,
                 BITWISE_XOR_LONG, CASE, CEIL_DOUBLE, CEIL_FLOAT, COALESCE, CONCAT, COS, COT, CURRENT_USER, CURSOR_EQ,
                 CURSOR_GT, CURSOR_LT, DATEDIFF, DATE_TRUNC, DAY, DAYS_IN_MONTH, DAY_OF_WEEK, DAY_OF_WEEK_SUNDAY_FIRST,
                 DEGREES, DIV_DOUBLE, DIV_FLOAT, DIV_INT, DIV_LONG, DUMP_MEMORY_USAGE, DUMP_THREAD_STACKS, EQ_BINARY,
                 EQ_BOOLEAN, EQ_BOOLEAN_CHAR, EQ_BYTE, EQ_CHAR, EQ_DATE, EQ_DOUBLE, EQ_DOUBLE_KEY, EQ_GEOHASH, EQ_GEOHASH_STR, EQ_INT,
                 EQ_INTERVAL, EQ_INT_STR, EQ_IPV4, EQ_LONG, EQ_LONG128, EQ_LONG256, EQ_LONG256_STR, EQ_LONG_CHAR,
                 EQ_SHORT, EQ_STR, EQ_STR_CHAR, EQ_SYMBOL, EQ_SYMBOL_CHAR, EQ_SYMBOL_LONG, EQ_SYMBOL_STR, EQ_TIMESTAMP,
                 EQ_TIMESTAMP_KEY, EQ_UUID, EQ_UUID_STR, EQ_VARCHAR, EQ_VARCHAR_STR, EXP, EXTRACT, FLOOR_DOUBLE, FLOOR_FLOAT,
                 FLUSH_QUERY_CACHE, FOLDED, GLOB, HOUR, ILIKE, INTERVAL_END, INTERVAL_START, INT_ARRAY_DEREFERENCE,
                 INT_INTERVAL, INT_PLUS_IPV4, IN_CHAR, IN_DOUBLE, IN_IPV4, IN_LONG, IN_LONG256, IN_STR, IN_SYMBOL,
                 IN_UUID, IN_VARCHAR, IN_VARCHAR_ARRAY, IPV4_CONTAINED_BY, IPV4_CONTAINED_BY_OR_EQUAL, IPV4_CONTAINS,
                 IPV4_CONTAINS_OR_EQUAL, IPV4_MINUS_INT, IPV4_MINUS_IPV4, IPV4_PLUS_INT, IS_END_OF_MONTH, IS_LEAP_YEAR,
                 JSON_EXTRACT, L2PRICE, LEFT, LENGTH_BINARY, LENGTH_BYTES, LENGTH_STR, LENGTH_SYMBOL, LENGTH_VARCHAR,
                 LIKE, LN, LOG, LOWER, LPAD, LTRIM, LT_CHAR, LT_DATE, LT_DOUBLE, LT_INT, LT_IPV4, LT_LONG, LT_LONG256,
                 LT_STR, LT_STR_VARCHAR, LT_TIMESTAMP, LT_VARCHAR, LT_VARCHAR_STR, MAKE_GEOHASH, MATCH, MD5, MICROS,
                 MID_PRICE, MILLIS, MINUTE, MONTH, MUL_DOUBLE, MUL_FLOAT, MUL_INT, MUL_LONG, NANOS, NEG_BYTE,
                 NEG_DOUBLE, NEG_FLOAT, NEG_INT, NEG_LONG, NEG_SHORT, NETMASK, NOT, NOT_EQ_ALL, NOT_MATCH,
                 NOW, NULLIF, OR, PG_POSTMASTER_START_TIME, PIVOT_SNAP, POSITION, POWER, QUOTE_IDENT, RADIANS, RECORD_FIELD,
                 RELOAD_CONFIG, REM_DOUBLE, REM_FLOAT, REM_INT, REM_LONG, REPLACE, RIGHT, ROUND_DOUBLE,
                 ROUND_DOUBLE_ZERO_SCALE, ROUND_DOWN_DOUBLE, ROUND_HALF_EVEN_DOUBLE, ROUND_UP_DOUBLE, RPAD, RTRIM,
                 SECOND, SESSION_USER, SHA1, SHA256, SIGN_BYTE, SIGN_DOUBLE, SIGN_FLOAT, SIGN_INT, SIGN_LONG,
                 SIGN_SHORT, SIN, SIZE_PRETTY, SPLIT_PART, SPREAD, SPREAD_BPS, SQRT, STARTS_WITH, STRPOS, SUBSTRING,
                 SUB_DOUBLE, SUB_FLOAT, SUB_INT, SUB_LONG, SUB_TIMESTAMP_LONG, SWITCH, SYSDATE, SYSTIMESTAMP,
                 SYSTIMESTAMP_NS, TAN, TIMESTAMP_CEIL, TIMESTAMP_FLOOR, TIMESTAMP_FLOOR_FROM, TIMESTAMP_FLOOR_OFFSET,
                 TIMESTAMP_FLOOR_OFFSET_UTC, TIMESTAMP_SEQUENCE, TIMESTAMP_SHUFFLE, TODAY, TOMORROW, TO_CHAR_BINARY,
                 TO_DATE, TO_LONG128, TO_LONG256, TO_PG_DATE, TO_STR, TO_TIMESTAMP, TO_TIMEZONE, TO_UTC, TO_UUID, TRIM,
                 TXID_CURRENT, UPPER, WEEK_OF_YEAR, WEIGHTED_MID_PRICE, WITHIN_BOX, WITHIN_GEOHASH, WITHIN_RADIUS, YEAR,
                 YESTERDAY -> false;
        };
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

    /** Whether an execution gives {@code expr} one value for all rows. */
    static boolean isFixed(BoundExpression expr) {
        return (expr.getFunctionFlags() & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0;
    }
}
