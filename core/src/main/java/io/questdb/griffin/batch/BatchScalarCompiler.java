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
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.PolicyTextFunctionFactory;
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.griffin.engine.functions.TemporalTextFunctionFactory;
import io.questdb.griffin.engine.functions.bool.EagerAndFunctionFactory;
import io.questdb.griffin.engine.functions.bool.GuardedFilterFunctionFactory;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.engine.functions.rnd.RndFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.DirectIntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The routing table of a call: binds the route its factory takes, or the operation its resolved overload declares, to
 * its batch implementation, and declares whether a row of the call can fail. Each factory of the registry declares its
 * route, and each route compiles every argument shape the binder accepts: no call evaluates its legacy function in its
 * place.
 */
final class BatchScalarCompiler {
    /**
     * The kernel of {@code call}: a {@link BatchKernelFactory} extension compiles its own, the generator of a random
     * function draws its values, the function of a call that reads no record computes them, and otherwise the operation
     * the overload declares binds them. Every argument shape the binder accepts has its kernel.
     */
    static BatchKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        return switch (call.getOverload().getImplementation()) {
            case BatchKernelFactory<?> extension -> owner.extension(call, input, extension);
            case RndFunctionFactory _ -> random(call, owner);
            case RecordFreeFunctionFactory _ -> recordFree(call, owner);
            case TemporalTextFunctionFactory factory -> BatchPrimitiveComparison.temporalText(call, factory, input, owner);
            case PolicyTextFunctionFactory _ -> BatchPrimitiveComparison.policyText(call, input, owner);
            case GuardedFilterFunctionFactory _ -> guardedFilter(call, input, owner);
            default -> operation(call, input, owner);
        };
    }

    /**
     * Whether a row of {@code call} itself can raise an error, which forbids evaluating it ahead of its consumer; its
     * operands declare their own, see {@link BatchExpressionCompiler#call}.
     */
    static boolean canFail(FunctionExpression call) {
        return switch (call.getOverload().getImplementation()) {
            case BatchKernelFactory<?> extension -> !extension.canReadAhead();
            // a draw in a range or at a rate that the arguments set divides by them
            case RndFunctionFactory _ -> call.getArgumentCount() > 0 && ValueFamily.of(call.getDataType()) == ValueFamily.PRIMITIVE;
            // the call's own function computes the value, as legacy's does
            case RecordFreeFunctionFactory _ -> true;
            case TemporalTextFunctionFactory factory -> factory.isFallible(call.getArguments());
            // EagerAndFunctionFactory only appears inside guarded_filter guards (instantiated as a Function)
            case PolicyTextFunctionFactory _, EagerAndFunctionFactory _, GuardedFilterFunctionFactory _ -> false;
            default -> {
                // a call that no kernel computes, such as a cursor argument, the function of the call that reads it
                // computes, which can fail
                final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
                yield operation == null || canFail(call, operation);
            }
        };
    }

    private static boolean canFail(FunctionExpression call, ScalarLowering.Operation operation) {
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
            case INTERVAL -> !BatchInterval.isFixed(call.argumentAt(0)) || !BatchInterval.isFixed(call.argumentAt(1));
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

    /**
     * The operation the overload of {@code call} declares. Each factory of the registry declares its route, which
     * {@code ScalarLoweringTest} checks: a factory without one breaks the contract of a batch function.
     */
    private static ScalarLowering.Operation operation(FunctionExpression call) {
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        if (operation == null) {
            throw new AssertionError("function declares no batch route: " + call.getOverload().getFactory().getSignature());
        }
        return operation;
    }

    private static BatchKernel operation(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        return switch (operation(call)) {
            case ABS_DECIMAL, ADD_DECIMAL, CEIL_DECIMAL, DIV_DECIMAL, FLOOR_DECIMAL, MUL_DECIMAL, NEG_DECIMAL, REM_DECIMAL,
                 ROUND_DECIMAL, ROUND_DOWN_DECIMAL, ROUND_HALF_EVEN_DECIMAL, ROUND_UP_DECIMAL, SIGN_DECIMAL, SUB_DECIMAL ->
                    BatchDecimalOperation.compile(call, input, owner);
            case ABS_DOUBLE, ABS_INT, ABS_LONG, ABS_SHORT, ACOS, ADD_DOUBLE, ADD_FLOAT, ADD_INT, ADD_LONG, AND, ASIN, ATAN, ATAN2,
                 BITWISE_AND_INT, BITWISE_AND_IPV4, BITWISE_AND_LONG, BITWISE_NOT_INT, BITWISE_NOT_IPV4, BITWISE_NOT_LONG, BITWISE_OR_INT,
                 BITWISE_OR_IPV4, BITWISE_OR_LONG, BITWISE_XOR_INT, BITWISE_XOR_LONG, CEIL_DOUBLE, CEIL_FLOAT, COS, COT, DEGREES,
                 DIV_DOUBLE, DIV_FLOAT, DIV_INT, DIV_LONG, EQ_DOUBLE, EQ_INT, EQ_LONG, EXP, FLOOR_DOUBLE, FLOOR_FLOAT, INT_PLUS_IPV4,
                 IPV4_MINUS_INT, IPV4_MINUS_IPV4, IPV4_PLUS_INT, LN, LOG, LT_DOUBLE, LT_INT, LT_LONG, MUL_DOUBLE, MUL_FLOAT, MUL_INT,
                 MUL_LONG, NEG_BYTE, NEG_DOUBLE, NEG_FLOAT, NEG_INT, NEG_LONG, NEG_SHORT, NOT, OR, POWER, RADIANS, REM_DOUBLE, REM_FLOAT,
                 REM_INT, REM_LONG, ROUND_DOUBLE, ROUND_DOUBLE_ZERO_SCALE, ROUND_DOWN_DOUBLE, ROUND_HALF_EVEN_DOUBLE, ROUND_UP_DOUBLE,
                 SIGN_BYTE, SIGN_DOUBLE, SIGN_FLOAT, SIGN_INT, SIGN_LONG, SIGN_SHORT, SIN, SQRT, SUB_DOUBLE, SUB_FLOAT, SUB_INT, SUB_LONG,
                 TAN -> BatchArithmetic.compile(call, input, owner);
            case ADD_LONG256, MAKE_GEOHASH, TO_LONG128, TO_LONG256, TO_UUID -> BatchWideCast.operation(call, input, owner);
            case ADD_TIMESTAMP_LONG, DATEADD, DATEADD_WITH_TIMEZONE, DATEDIFF, EXTRACT, INTERVAL_END, INTERVAL_START, NOW,
                 PG_POSTMASTER_START_TIME, SUB_TIMESTAMP_LONG, SYSDATE, SYSTIMESTAMP, SYSTIMESTAMP_NS, TIMESTAMP_CEIL, TIMESTAMP_FLOOR,
                 TIMESTAMP_FLOOR_FROM, TIMESTAMP_FLOOR_OFFSET, TIMESTAMP_FLOOR_OFFSET_UTC, TIMESTAMP_SEQUENCE, TIMESTAMP_SHUFFLE, TO_DATE,
                 TO_PG_DATE, TO_TIMESTAMP, TO_TIMEZONE, TO_UTC -> BatchTemporal.compile(call, input, owner);
            case ARRAY_ADD, ARRAY_BUILD, ARRAY_CUM_SUM, ARRAY_DIV, ARRAY_ELEMENTWISE, ARRAY_FLATTEN, ARRAY_LITERAL, ARRAY_MATMUL, ARRAY_MUL,
                 ARRAY_NEG, ARRAY_REVERSE, ARRAY_ROUND, ARRAY_SHIFT, ARRAY_SORT, ARRAY_SUB, ARRAY_TRANSPOSE -> BatchArrayTransform.compile(call, input, owner);
            case ARRAY_AVG, ARRAY_COUNT, ARRAY_DIM_LENGTH, ARRAY_DOT_PRODUCT, ARRAY_EQ, ARRAY_INSERTION_POINT, ARRAY_MAX, ARRAY_MIN,
                 ARRAY_POSITION, ARRAY_SCALAR_DOT_PRODUCT, ARRAY_STDDEV_POP, ARRAY_STDDEV_SAMP, ARRAY_SUM -> BatchArrayOperand.compile(call, input, owner);
            case ARRAY_SUBSCRIPT -> ColumnType.isArray(call.getDataType())
                    ? BatchArrayTransform.compile(call, input, owner) : BatchArrayOperand.compile(call, input, owner);
            case BASE64, BAR, SIZE_PRETTY, TO_CHAR_BINARY -> BatchTextFormat.compile(call, input, owner);
            case BETWEEN -> BatchBetween.compile(call, input, owner);
            case CANCEL_QUERY -> BatchCatalogue.cancel(call, input, owner);
            case CASE, COALESCE, NULLIF, SWITCH -> conditional(call, input, owner);
            case CAST -> owner.cast(call, input);
            case CONCAT -> BatchConcatText.compile(call, input, owner);
            case CURRENT_USER, SESSION_USER -> BatchCatalogue.user(call, owner);
            case CURSOR_EQ, CURSOR_GT, CURSOR_LT -> BatchCursorComparison.compile(call, input, owner);
            // the factory returns an argument that is not a timestamp, which it does not truncate
            case DATE_TRUNC -> ColumnType.isTimestamp(call.getDataType()) ? BatchTemporal.compile(call, input, owner)
                    : owner.argumentValue(call.argumentAt(1), input);
            case DAY -> BatchTimestampPart.compile(call, input, owner, TimestampDriver::getDayOfMonth);
            case DAY_OF_WEEK -> BatchTimestampPart.compile(call, input, owner, TimestampDriver::getDayOfWeek);
            case DAY_OF_WEEK_SUNDAY_FIRST -> BatchTimestampPart.compile(call, input, owner, TimestampDriver::getDayOfWeekSundayFirst);
            case DAYS_IN_MONTH -> BatchTimestampPart.compile(call, input, owner, TimestampDriver::getDaysPerMonth);
            case HOUR -> BatchTimestampPart.compile(call, input, owner, TimestampDriver::getHourOfDay);
            case IS_END_OF_MONTH -> BatchTimestampPart.compile(call, input, owner, (driver, ts) -> driver.isEndOfMonth(ts) ? 1 : 0);
            case IS_LEAP_YEAR -> BatchTimestampPart.compile(call, input, owner, (driver, ts) -> driver.isLeapYear(ts) ? 1 : 0);
            case MICROS -> BatchTimestampPart.compile(call, input, owner, TimestampDriver::getMicrosOfMilli);
            case MILLIS -> BatchTimestampPart.compile(call, input, owner, TimestampDriver::getMillisOfSecond);
            case MINUTE -> BatchTimestampPart.compile(call, input, owner, TimestampDriver::getMinuteOfHour);
            case MONTH -> BatchTimestampPart.compile(call, input, owner, TimestampDriver::getMonthOfYear);
            case NANOS -> BatchTimestampPart.compile(call, input, owner, TimestampDriver::getNanosOfMicros);
            case SECOND -> BatchTimestampPart.compile(call, input, owner, TimestampDriver::getSecondOfMinute);
            case WEEK_OF_YEAR -> BatchTimestampPart.compile(call, input, owner, TimestampDriver::getWeek);
            case YEAR -> BatchTimestampPart.compile(call, input, owner, TimestampDriver::getYear);
            case DUMP_MEMORY_USAGE, DUMP_THREAD_STACKS, FLUSH_QUERY_CACHE, RELOAD_CONFIG, TXID_CURRENT -> BatchCatalogue.operation(call, owner);
            case EQ_BINARY, EQ_STR, EQ_STR_CHAR, EQ_SYMBOL, EQ_SYMBOL_CHAR, EQ_SYMBOL_STR, EQ_VARCHAR, EQ_VARCHAR_STR, LT_STR,
                 LT_STR_VARCHAR, LT_VARCHAR, LT_VARCHAR_STR -> BatchTextComparison.compile(call, input, owner);
            case EQ_BOOLEAN, EQ_BOOLEAN_CHAR, EQ_BYTE, EQ_CHAR, EQ_DATE, EQ_DOUBLE_KEY, EQ_INT_STR, EQ_IPV4, EQ_LONG_CHAR, EQ_SHORT, EQ_TIMESTAMP,
                 EQ_TIMESTAMP_KEY, LT_CHAR, LT_DATE, LT_IPV4, LT_TIMESTAMP -> BatchPrimitiveComparison.compile(call, input, owner);
            case EQ_DECIMAL, LT_DECIMAL -> BatchDecimalInput.compare(call, input, owner);
            case BETWEEN_DECIMAL -> BatchDecimalInput.between(call, input, owner);
            case EQ_GEOHASH, EQ_GEOHASH_STR, EQ_INTERVAL, EQ_LONG256_STR, EQ_SYMBOL_LONG, EQ_SYMBOL_TIMESTAMP, EQ_UUID_STR ->
                    BatchTypedEquality.compile(call, input, owner);
            case EQ_LONG128, EQ_LONG256, EQ_UUID, LT_LONG256 -> BatchWideComparison.compile(call, input, owner);
            case FROM_BASE64 -> BatchTextTransform.decode(call, input, owner);
            case GEO_DISTANCE_METERS, GEO_WITHIN_RADIUS_LATLON, WITHIN_BOX, WITHIN_RADIUS -> BatchGeo.compile(call, input, owner);
            case GLOB, ILIKE, LIKE, MATCH, NOT_MATCH -> BatchRegex.compile(call, input, owner);
            case GREATEST, LEAST -> ColumnType.isDecimal(call.getDataType()) ? new BatchNumericExtreme(call, input, owner) : BatchNumericExtreme.number(call, input, owner);
            case IN_CHAR, IN_DOUBLE, IN_IPV4, IN_LONG, IN_LONG256, IN_STR, IN_SYMBOL, IN_SYMBOL_CURSOR, IN_TIMESTAMP, IN_TIMESTAMP_INTERVAL,
                 IN_UUID, IN_VARCHAR -> BatchInSet.compile(call, input, owner);
            case IN_VARCHAR_ARRAY -> BatchVarcharArrayMembership.compile(call, input, owner);
            // pg_index.indkey is an INT, not an int vector: IntArrayDereferenceHackFunctionFactory reads 0 for any subscript
            case INT_ARRAY_DEREFERENCE -> (FixedWidthKernel) row -> 0;
            case INT_INTERVAL, INTERVAL, TODAY, TOMORROW, YESTERDAY -> BatchInterval.compile(call, input, owner);
            case IPV4_CONTAINED_BY, IPV4_CONTAINED_BY_OR_EQUAL, IPV4_CONTAINS, IPV4_CONTAINS_OR_EQUAL -> BatchSubnet.compile(call, input, owner);
            case JSON_EXTRACT -> ColumnType.isVarcharOrString(call.getDataType()) ? BatchJson.text(call, input, owner) : BatchJson.number(call, input, owner);
            case L2PRICE, L2PRICE_ARRAY, MID_PRICE, SPREAD, SPREAD_BPS, WEIGHTED_MID_PRICE -> BatchFinance.compile(call, input, owner);
            case LATERAL_LIMIT -> owner.lateralLimit(call, input);
            case LEFT, RIGHT, SUBSTRING -> BatchTextSlice.compile(call, input, owner);
            case LENGTH_BINARY, LENGTH_BYTES, LENGTH_STR, LENGTH_SYMBOL, LENGTH_VARCHAR, POSITION, STARTS_WITH, STRPOS ->
                    BatchTextSearch.compile(call, input, owner);
            case LOWER, LTRIM, MD5, QUOTE_IDENT, RTRIM, SHA1, SHA256, TRIM, UPPER -> BatchTextTransform.unary(call, input, owner);
            case LPAD, RPAD -> BatchTextPadding.compile(call, input, owner);
            case FOLDED -> throw new AssertionError("binding folds the call to the constant its factory returns");
            case NETMASK -> netmask(call, input, owner);
            case NOT_EQ_ALL -> BatchVarcharArrayMembership.excludesAll(call, input, owner);
            case PIVOT_SNAP -> BatchConditional.pivotSnap(call, input, owner);
            case RECORD_FIELD -> owner.field(call, input);
            case REGEXP_REPLACE -> BatchRegexReplace.compile(call, input, owner);
            case REPLACE -> BatchTextReplace.compile(call, input, owner);
            case SPLIT_PART -> BatchSplitPart.compile(call, input, owner);
            case STRING_ARRAY_SUBSCRIPT -> BatchStringArray.subscript(call, input, owner);
            case TO_STR -> BatchTemporal.format(call, input, owner);
            case WITHIN_GEOHASH -> BatchGeo.within(call, input, owner);
        };
    }

    private static BatchKernel conditional(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        return switch (ValueFamily.of(call.getDataType())) {
            case PRIMITIVE, SYMBOL, FUNCTION -> BatchConditional.compile(call, input, owner);
            case TEXT -> BatchTextConditional.compile(call, input, owner);
            case GEOHASH, FIXED_DECIMAL, DECIMAL, BINARY, VALUE128, LONG256, INTERVAL, ARRAY, NULL -> BatchWideConditional.compile(call, input, owner);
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

    private static FixedWidthKernel netmask(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final TextKernel subnet = owner.text(call.argumentAt(0), input);
        return row -> Numbers.getIPv4NetmaskOrNull(subnet.ascii(row));
    }

    /** The values the generator of a random function draws from the execution's random source, by the type of the call. */
    private static BatchKernel random(FunctionExpression call, BatchExpressionCompiler owner) {
        return switch (ValueFamily.of(call.getDataType())) {
            case PRIMITIVE, FUNCTION -> BatchRandom.compile(call, owner);
            case TEXT, SYMBOL, BINARY -> BatchRandom.text(call, owner);
            case GEOHASH, FIXED_DECIMAL, DECIMAL, VALUE128, LONG256, INTERVAL, ARRAY -> BatchRandomWide.compile(call, owner);
            // a NULL of no type, which no value is written for
            case NULL -> (BatchKernel) (row, output) -> {
            };
        };
    }

    /** Evaluates the row-independent guard at open and applies the filter only when the guard is false. */
    private static FixedWidthKernel guardedFilter(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final GuardedFilter guarded = owner.register(new GuardedFilter(call.argumentAt(0)));
        guarded.filter = owner.argument(call.argumentAt(1), ColumnType.BOOLEAN, input);
        return guarded;
    }

    /** The value of a call that reads no record, which the call's function computes for the execution. */
    private static BatchKernel recordFree(FunctionExpression call, BatchExpressionCompiler owner) {
        final RecordFreeCall operation = owner.register(new RecordFreeCall(call));
        return call.getDataType() == ColumnType.STRING ? operation.text() : (FixedWidthKernel) operation::get;
    }

    private static final class GuardedFilter implements FixedWidthKernel, BatchKernel.Preparable, BatchKernel.State {
        private static final FixedWidthKernel PASS_ALL = new FixedWidthKernel() {
            @Override
            public void filterSelected(DirectIntList rows, long from) {
            }

            @Override
            public long get(int row) {
                return 1;
            }

            @Override
            public boolean isConstant() {
                return true;
            }

            @Override
            public void select(int count, DirectIntList matches) {
                for (int row = 0; row < count; row++) {
                    matches.add(row);
                }
            }
        };
        private FixedWidthKernel filter;
        private Function guard;
        private @Nullable BoundExpression guardExpression;
        private @Nullable ObjList<MemoizerFunction> guardWaits;
        private boolean isFilterApplied;
        private boolean isGuardOpen;

        private GuardedFilter(BoundExpression guardExpression) {
            this.guardExpression = guardExpression;
        }

        @Override
        public void close() {
            guard = Misc.free(guard);
            guardWaits = null;
        }

        @Override
        public void cursorClosed() {
            if (isGuardOpen) {
                isGuardOpen = false;
                clearGuardWaits();
                guard.cursorClosed();
            }
        }

        @Override
        public void filterSelected(DirectIntList rows, long from) {
            if (isFilterApplied) {
                filter.filterSelected(rows, from);
            }
        }

        @Override
        public FixedWidthKernel forBatch(int count) {
            return isFilterApplied ? filter.forBatch(count) : PASS_ALL;
        }

        @Override
        public long get(int row) {
            return !isFilterApplied || filter.get(row) != 0 ? 1 : 0;
        }

        @Override
        public void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
            isGuardOpen = true;
            try {
                isFilterApplied = GuardedFilterFunctionFactory.isFilterApplied(guard, context);
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                isGuardOpen = false;
                clearGuardWaits();
                throw th;
            }
            isGuardOpen = false;
            clearGuardWaits();
        }

        @Override
        public void prepare(BatchExpressionCompiler compiler) throws SqlException {
            final BoundExpression expression = guardExpression;
            guardExpression = null;
            guardWaits = BatchOpen.canSuspend(expression, null) ? new ObjList<>() : null;
            guard = compiler.getInstantiator().instantiateBatchExpression(expression, new OutputSchema(), null, compiler.getExecutionContext(), guardWaits);
        }

        @Override
        public void select(int count, DirectIntList matches) {
            if (isFilterApplied) {
                filter.select(count, matches);
            } else {
                PASS_ALL.select(count, matches);
            }
        }

        private void clearGuardWaits() {
            if (guardWaits != null) {
                for (int i = 0, n = guardWaits.size(); i < n; i++) {
                    guardWaits.getQuick(i).clearMemo();
                }
            }
        }
    }
}
