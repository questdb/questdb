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

package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.DecimalDigits;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.FixedBits;
import io.questdb.griffin.batch.plan.BatchPlanGenerator;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.FilteredAggregateFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.groupby.ApproxPercentileLongGroupByDefaultFunctionFactory;
import io.questdb.griffin.engine.groupby.hyperloglog.HyperLogLog;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.UnaryPlan;
import io.questdb.std.Decimals;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The routing table of the aggregate families: the kernel a bound aggregate call binds and how the partial states of
 * its family merge, each an exhaustive switch over {@link AggregateLowering.Family}. An extension may supply its own
 * kernel. An aggregation uses kernels when every call has one, see {@code isRouted}.
 */
public final class BatchAggregateCompiler {
    // the most digits of the values of a DECIMAL256 sum that fewer than 2^63 rows add up within 256 bits: a value has
    // fewer than 10^57 in magnitude, and 10^57 * 2^63 < 2^255
    private static final int EXACT_WIDE_SUM_DIGITS = 57;
    // the digits of the largest count of the rows of a group, below 2^63
    public static final int GROUP_COUNT_DIGITS = 19;

    private BatchAggregateCompiler() {
    }

    /**
     * {@code calls} for the kernels of an execution of {@code scope}, see
     * {@link #bind(FunctionExpression, LogicalPlan, OutputSchema, RecordMetadata, FunctionInstantiator, SqlExecutionContext)},
     * which the caller frees.
     */
    public static ObjList<AggregateCall> bind(ObjList<FunctionExpression> calls, @Nullable LogicalPlan rows, OutputSchema schema, RecordMetadata input,
                                              ExecutionScope scope) throws SqlException {
        final int count = calls.size();
        final ObjList<AggregateCall> bound = new ObjList<>(count);
        try {
            for (int i = 0; i < count; i++) {
                bound.add(bind(calls.getQuick(i), rows, schema, input, scope.getFunctionInstantiator(), scope.getExecutionContext()));
            }
            return bound;
        } catch (Throwable th) {
            Misc.freeObjList(bound, th);
            throw th;
        }
    }

    /**
     * {@code call}, a call of a family without a FILTER over rows of {@code input}, which {@code schema} describes, for the
     * Rust kernels. The constant arguments that shape a kernel, such as a precision or a delimiter, are read once, as
     * functions over {@code input}. A percentile of the execution stays with the call, which the caller frees.
     * {@code rows}: the plan of the rows, see {@link #argumentTypes(FunctionExpression, LogicalPlan)}.
     */
    public static AggregateCall bind(FunctionExpression call, @Nullable LogicalPlan rows, OutputSchema schema, RecordMetadata input,
                                     FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        final AggregateLowering.Family family = call.getOverload().getAggregateLowering();
        assert family != null : call.getSignature();
        final int type = argumentType(call, 0);
        final CairoConfiguration configuration = context.getCairoEngine().getConfiguration();
        // the constants that shape a kernel are those create.rs lists; an error of a group that names no place in the
        // query has the position 0
        return switch (family) {
            case APPROX_COUNT_DISTINCT -> shaped(call, 0, precision(call, schema, input, instantiator, context));
            case APPROX_MEDIAN ->
                    shaped(call, 0, histogramPrecision(call, schema, input, instantiator, context), call.getPosition(), 0,
                            Double.doubleToRawLongBits(0.5));
            case APPROX_PERCENTILE, PERCENTILE_CONT, PERCENTILE_DISC ->
                    new PercentileCall(family, type, instantiator.instantiateBatchExpression(call.argumentAt(1), schema, input, context, null),
                            call.argumentAt(1).getPosition(),
                            family == AggregateLowering.Family.APPROX_PERCENTILE ? histogramPrecision(call, schema, input, instantiator, context) : 0,
                            call.getPosition());
            case ARG_MAX, ARG_MIN, AVG, AVG_RESCALE, BIT_AND, BIT_OR, BIT_XOR, BOOL_AND, BOOL_OR, CORR, COUNT,
                 COUNT_DISTINCT, COUNT_STAR, COVAR_POP,
                 COVAR_SAMP, FIRST, FIRST_NOT_NULL, HAVERSINE_DIST_DEG, IS_ORDERED, KSUM, KURTOSIS_POP, KURTOSIS_SAMP,
                 LAST, LAST_NOT_NULL, MAX, MIN,
                 NSUM, REGR_INTERCEPT, REGR_R2, REGR_SLOPE, SKEWNESS_POP, SKEWNESS_SAMP, STDDEV_POP, STDDEV_SAMP, SUM,
                 TWAP, VAR_POP, VAR_SAMP,
                 VWAP, WEIGHTED_AVG, WEIGHTED_STDDEV_FREQ, WEIGHTED_STDDEV_REL ->
                    unshaped(family, argumentTypes(call, rows), call.getDataType(), call.getPosition());
            case ARRAY_AGG ->
                    shaped(call, 0, Math.min(configuration.maxArrayElementCount(), Integer.MAX_VALUE / Double.BYTES));
            case ARRAY_ELEM_AVG, ARRAY_ELEM_MAX, ARRAY_ELEM_MIN, ARRAY_ELEM_SUM ->
                    shaped(call, 0, configuration.maxArrayElementCount());
            case GEOMEAN -> {
                final IntList types = argumentTypes(call, rows);
                yield types.size() == 0 ? shaped(call, call.getPosition(), constant(call, 0, schema, input, instantiator, context))
                        : unshaped(family, types, call.getDataType(), call.getPosition());
            }
            case GROUPING -> throw new AssertionError("the grouping sets of a plan tell what GROUPING() returns");
            // the threads number the texts of a computed SYMBOL in the order in which they meet them
            case MODE -> shaped(call, 0, Double.doubleToRawLongBits(configuration.getSqlFastMapLoadFactor()),
                    ColumnType.isSymbol(type) && !isStaticSymbol(call.argumentAt(0), schema, input) ? 1 : 0);
            case SPARKLINE -> {
                final int position = call.argumentAt(0).getPosition();
                // a character of the result has 3 bytes
                final int maxValues = configuration.getStrFunctionMaxBufferLength() / 3;
                final long noBound = Double.doubleToRawLongBits(Double.NaN);
                yield call.getArgumentCount() == 1
                        ? shaped(call, position, noBound, noBound, 0, 0, position, -1, maxValues)
                        : shaped(call, position, constant(call, 1, schema, input, instantiator, context), constant(call, 2, schema, input, instantiator, context),
                        1, constant(call, 3, schema, input, instantiator, context), position, call.argumentAt(3).getPosition(), maxValues);
            }
            // only a STRING result has a limit, as in legacy
            case STRING_AGG -> {
                final int position = call.argumentAt(0).getPosition();
                yield shaped(call, position, constant(call, 1, schema, input, instantiator, context),
                        ColumnType.tagOf(type) == ColumnType.STRING ? configuration.getStrFunctionMaxBufferLength() : Long.MAX_VALUE, position);
            }
            case STRING_DISTINCT_AGG -> shaped(call, 0, constant(call, 1, schema, input, instantiator, context));
        };
    }

    /**
     * Whether the aggregate of {@code plan} reads no column of its rows: it has a single group, and every call is a
     * {@code count(*)} without a filter, whose kernel counts the rows of a batch from their number alone, so that the
     * aggregate need not read an input that reports its size.
     */
    public static boolean isRowCountOnly(AggregatePlan plan) {
        final ObjList<FunctionExpression> calls = plan.getAggregates();
        if (!plan.isSingleGroup() || calls.size() == 0) {
            return false;
        }
        for (int i = 0, n = calls.size(); i < n; i++) {
            final FunctionFactoryDescriptor overload = calls.getQuick(i).getOverload();
            if (overload.getImplementation() instanceof FilteredAggregateFactory || overload.getAggregateLowering() != AggregateLowering.Family.COUNT_STAR) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether every call of {@code plan}, a single-group aggregate, is an unfiltered {@code count_distinct(sym)}
     * over a direct static {@code SYMBOL} input column, eligible for early-exit symbol distinct counting.
     */
    public static boolean isSymbolDistinctCountOnly(AggregatePlan plan) {
        final ObjList<FunctionExpression> calls = plan.getAggregates();
        if (!plan.isSingleGroup() || calls.size() == 0 || BatchPlanGenerator.canInputFail(plan.getChild())) {
            return false;
        }
        final OutputSchema input = plan.getChild().getOutput();
        for (int i = 0, n = calls.size(); i < n; i++) {
            final FunctionExpression call = calls.getQuick(i);
            final FunctionFactoryDescriptor overload = call.getOverload();
            if (overload.getImplementation() instanceof FilteredAggregateFactory
                    || overload.getAggregateLowering() != AggregateLowering.Family.COUNT_DISTINCT
                    || call.getArgumentCount() != 1) {
                return false;
            }
            final BoundExpression arg = call.argumentAt(0);
            if (!(arg instanceof ColumnExpression col) || col.isCast() || !ColumnType.isSymbol(col.getDataType())) {
                return false;
            }
            final int inputIdx = input.getColumnIndexById(col.getColumnId());
            if (inputIdx < 0 || !input.isSymbolTableStatic(inputIdx)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether {@code plan} is an unfiltered single-group aggregate whose calls are all in
     * {@code COUNT(*)}, {@code COUNT(col)}, {@code MIN(col)}, {@code MAX(col)} over direct
     * input columns with types supported by Parquet row-group statistics aggregation.
     */
    public static boolean isParquetMetadataAggEligible(AggregatePlan plan) {
        final ObjList<FunctionExpression> calls = plan.getAggregates();
        if (!plan.isSingleGroup() || calls.size() == 0) {
            return false;
        }
        final OutputSchema input = plan.getChild().getOutput();
        for (int i = 0, n = calls.size(); i < n; i++) {
            final FunctionExpression call = calls.getQuick(i);
            final FunctionFactoryDescriptor overload = call.getOverload();
            if (overload.getImplementation() instanceof FilteredAggregateFactory) {
                return false;
            }
            final AggregateLowering.Family family = overload.getAggregateLowering();
            if (family == null) {
                return false;
            }
            switch (family) {
                case COUNT_STAR -> {
                    if (call.getArgumentCount() != 0 || call.getDataType() != ColumnType.LONG) {
                        return false;
                    }
                }
                case COUNT -> {
                    if (call.getArgumentCount() != 1 || call.getDataType() != ColumnType.LONG) {
                        return false;
                    }
                    final BoundExpression arg = call.argumentAt(0);
                    if (!(arg instanceof ColumnExpression col) || col.isCast()) {
                        return false;
                    }
                    final int inputIdx = input.getColumnIndexById(col.getColumnId());
                    if (inputIdx < 0) {
                        return false;
                    }
                    final int argType = ColumnType.setDesignatedTimestampBit(col.getDataType(), false);
                    final int inputType = ColumnType.setDesignatedTimestampBit(input.getColumnType(inputIdx), false);
                    if (argType != inputType || !isSupportedParquetCountTag(ColumnType.tagOf(argType))) {
                        return false;
                    }
                }
                case MIN, MAX -> {
                    if (call.getArgumentCount() != 1) {
                        return false;
                    }
                    final BoundExpression arg = call.argumentAt(0);
                    if (!(arg instanceof ColumnExpression col) || col.isCast()) {
                        return false;
                    }
                    final int inputIdx = input.getColumnIndexById(col.getColumnId());
                    if (inputIdx < 0) {
                        return false;
                    }
                    final int argType = ColumnType.setDesignatedTimestampBit(col.getDataType(), false);
                    final int inputType = ColumnType.setDesignatedTimestampBit(input.getColumnType(inputIdx), false);
                    final int resType = ColumnType.setDesignatedTimestampBit(call.getDataType(), false);
                    if (argType != inputType || !isSupportedParquetExtremumTypes(argType, resType)) {
                        return false;
                    }
                }
                default -> {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean isSupportedParquetCountTag(int tag) {
        return switch (tag) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR,
                 ColumnType.INT, ColumnType.IPv4, ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP,
                 ColumnType.FLOAT, ColumnType.DOUBLE,
                 ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64,
                 ColumnType.VARCHAR, ColumnType.STRING, ColumnType.SYMBOL,
                 ColumnType.BINARY, ColumnType.UUID, ColumnType.LONG128, ColumnType.LONG256,
                 ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG -> true;
            default -> false;
        };
    }

    private static boolean isSupportedParquetExtremumTypes(int argType, int resType) {
        return switch (ColumnType.tagOf(argType)) {
            case ColumnType.BOOLEAN -> resType == ColumnType.DOUBLE;
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT -> resType == ColumnType.INT;
            case ColumnType.CHAR -> resType == ColumnType.CHAR;
            case ColumnType.IPv4 -> resType == ColumnType.IPv4;
            case ColumnType.LONG -> resType == ColumnType.LONG;
            case ColumnType.DATE -> resType == ColumnType.DATE;
            case ColumnType.TIMESTAMP -> resType == argType;
            case ColumnType.FLOAT -> resType == ColumnType.FLOAT;
            case ColumnType.DOUBLE -> resType == ColumnType.DOUBLE;
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64 ->
                    resType == argType;
            default -> false;
        };
    }

    /**
     * Whether {@code plan} is a single-group aggregate whose calls all read endpoints or counts of a guaranteed
     * non-null, ordered designated timestamp column from a table scan, eligible for {@link TimestampEndpoints}.
     */
    public static boolean isTimestampEndpointOnly(AggregatePlan plan) {
        final ObjList<FunctionExpression> calls = plan.getAggregates();
        if (!plan.isSingleGroup() || calls.size() == 0) {
            return false;
        }
        final LogicalPlan child = plan.getChild();
        final OutputSchema input = child.getOutput();
        final int tsIdx = input.getTimestampIndex();
        if (tsIdx < 0) {
            return false;
        }
        final PhysicalProperties.ScanDirection dir = PhysicalProperties.orderOf(child, tsIdx);
        if (dir != PhysicalProperties.ScanDirection.FORWARD && dir != PhysicalProperties.ScanDirection.BACKWARD) {
            return false;
        }
        final int tsColId = input.getColumnId(tsIdx);
        if (!hasNonNullNativeTimestamp(child, tsColId)) {
            return false;
        }
        boolean hasTimestampEndpoint = false;
        for (int i = 0, n = calls.size(); i < n; i++) {
            final FunctionExpression call = calls.getQuick(i);
            final FunctionFactoryDescriptor overload = call.getOverload();
            if (overload.getImplementation() instanceof FilteredAggregateFactory) {
                return false;
            }
            final AggregateLowering.Family family = overload.getAggregateLowering();
            if (family == null) {
                return false;
            }
            switch (family) {
                case COUNT_STAR -> {
                    if (call.getArgumentCount() != 0) {
                        return false;
                    }
                }
                case MIN, MAX, FIRST, LAST, FIRST_NOT_NULL, LAST_NOT_NULL, COUNT -> {
                    if (call.getArgumentCount() != 1) {
                        return false;
                    }
                    final BoundExpression arg = call.argumentAt(0);
                    if (!(arg instanceof ColumnExpression col)
                            || col.isCast()
                            || !ColumnType.isTimestamp(col.getDataType())
                            || input.getColumnIndexById(col.getColumnId()) != tsIdx) {
                        return false;
                    }
                    hasTimestampEndpoint = true;
                }
                default -> {
                    return false;
                }
            }
        }
        return hasTimestampEndpoint;
    }

    private static boolean hasNonNullNativeTimestamp(LogicalPlan plan, int columnId) {
        LogicalPlan current = plan;
        int colId = columnId;
        while (current != null) {
            if (current instanceof ScanPlan scan) {
                return scan.getNativeTimestampColumnId() == colId;
            }
            if (current instanceof FilterPlan || current instanceof LimitPlan || current instanceof SortPlan) {
                current = ((UnaryPlan) current).getChild();
            } else if (current instanceof ProjectPlan project) {
                final int idx = project.getOutput().getColumnIndexById(colId);
                if (idx < 0 || idx >= project.getExpressions().size()) {
                    return false;
                }
                final BoundExpression expr = project.getExpressions().getQuick(idx);
                if (!(expr instanceof ColumnExpression col) || col.isCast()) {
                    return false;
                }
                colId = col.getColumnId();
                current = project.getChild();
            } else {
                return false;
            }
        }
        return false;
    }

    /**
     * Whether the states of {@code call}, a call of a kernel, add floating-point numbers up, so that the digits of its
     * result depend on the order in which they merge. Every other family gives the result of all rows for any split of
     * them, merged in any order, unless it {@link #mergesInOrder merges in order} alone.
     */
    static boolean isRounded(FunctionExpression call) {
        call = call.withoutAggregateFilters();
        return switch (call.getOverload().getAggregateLowering()) {
            // those of decimals and integers are exact
            case AVG, AVG_RESCALE -> !ColumnType.isDecimal(argumentType(call, 0));
            case SUM ->
                    ColumnType.tagOf(argumentType(call, 0)) == ColumnType.DOUBLE || ColumnType.tagOf(argumentType(call, 0)) == ColumnType.FLOAT;
            case ARRAY_ELEM_AVG, ARRAY_ELEM_SUM, CORR, COVAR_POP, COVAR_SAMP, GEOMEAN, HAVERSINE_DIST_DEG, KSUM,
                 KURTOSIS_POP, KURTOSIS_SAMP, NSUM,
                 REGR_INTERCEPT, REGR_R2, REGR_SLOPE, SKEWNESS_POP, SKEWNESS_SAMP, STDDEV_POP, STDDEV_SAMP, VAR_POP,
                 VAR_SAMP, VWAP, WEIGHTED_AVG,
                 WEIGHTED_STDDEV_FREQ, WEIGHTED_STDDEV_REL -> true;
            case null, default -> false;
        };
    }

    /**
     * How a SAMPLE BY whose one fill is LINEAR interpolates the result of {@code call}, a call that has a kernel, in the
     * gaps between its buckets, as legacy's function declares it: haversine_dist_deg() interpolates its state, a call
     * of a variable-size result that legacy holds as more than one value refuses, and every other call interpolates
     * its result.
     */
    static Interpolation interpolation(FunctionExpression call) {
        final AggregateLowering.Family family = call.withoutAggregateFilters().getOverload().getAggregateLowering();
        if (call.getUnsupportedInterpolationFunction() != null) {
            return Interpolation.NONE;
        }
        return family == AggregateLowering.Family.HAVERSINE_DIST_DEG ? Interpolation.STATE : Interpolation.RESULT;
    }

    /**
     * Whether the result of {@code call}, an aggregate over the output of {@code input}, can fail as its group finishes,
     * which makes the result the error of its cell:
     * an average of a DECIMAL whose sum, rescaled to the scale of the result, can pass the digits of a Decimal256, a sum
     * of a DECIMAL256 that is not exact, see {@link #isExactWideSum}, a percentile, whose fraction can be out of range,
     * a sparkline, and a call that has no kernel of its family yet, whose legacy function computes the result. Every
     * other kernel finishes a group without failing: it counts, compares or copies the values, adds them up where they
     * neither wrap nor fail, or computes a DOUBLE.
     */
    public static boolean canFinishFail(FunctionExpression call, @Nullable LogicalPlan input) {
        call = call.withoutAggregateFilters();
        final AggregateLowering.Family family = call.getOverload().getAggregateLowering();
        if (family == null) {
            return true;
        }
        return switch (family) {
            case AVG, AVG_RESCALE -> ColumnType.isDecimal(argumentType(call, 0)) && !isExactAverage(call, input);
            case SUM ->
                    ColumnType.tagOf(argumentType(call, 0)) == ColumnType.DECIMAL256 && !isExactWideSum(call, input);
            case APPROX_MEDIAN, APPROX_PERCENTILE, PERCENTILE_CONT, PERCENTILE_DISC, SPARKLINE -> true;
            case APPROX_COUNT_DISTINCT, ARG_MAX, ARG_MIN, ARRAY_AGG, ARRAY_ELEM_AVG, ARRAY_ELEM_MAX, ARRAY_ELEM_MIN,
                 ARRAY_ELEM_SUM,
                 BIT_AND, BIT_OR, BIT_XOR, BOOL_AND, BOOL_OR, CORR, COUNT, COUNT_DISTINCT, COUNT_STAR, COVAR_POP,
                 COVAR_SAMP, FIRST,
                 FIRST_NOT_NULL, GEOMEAN, GROUPING, HAVERSINE_DIST_DEG, IS_ORDERED, KSUM, KURTOSIS_POP, KURTOSIS_SAMP,
                 LAST,
                 LAST_NOT_NULL, MAX, MIN, MODE, NSUM, REGR_INTERCEPT, REGR_R2, REGR_SLOPE, SKEWNESS_POP, SKEWNESS_SAMP,
                 STDDEV_POP,
                 STDDEV_SAMP, STRING_AGG, STRING_DISTINCT_AGG, TWAP, VAR_POP, VAR_SAMP, VWAP, WEIGHTED_AVG,
                 WEIGHTED_STDDEV_FREQ,
                 WEIGHTED_STDDEV_REL -> false;
        };
    }

    /**
     * Whether {@code call}, an average of a DECIMAL over the output of {@code input}, divides its sum without failing:
     * the sum of a group of fewer than 2^63 values, of at most the digits of its argument's values, see
     * {@link DecimalDigits#of}, plus the digits the division at the scale of the result adds, and one of rounding,
     * fits {@link Decimals#MAX_PRECISION} digits, as does the scale of the result, see {@code DecimalLimbs#average256}.
     */
    private static boolean isExactAverage(FunctionExpression call, @Nullable LogicalPlan input) {
        final int digits = DecimalDigits.of(input, call.argumentAt(0));
        final int argumentScale = ColumnType.getDecimalScale(argumentType(call, 0));
        final int resultScale = ColumnType.getDecimalScale(call.getDataType());
        return digits >= 0 && resultScale < Decimals.MAX_SCALE
                && digits + GROUP_COUNT_DIGITS + Math.max(0, resultScale - argumentScale) + 1 <= Decimals.MAX_PRECISION;
    }

    /**
     * Whether {@code call} counts the distinct values of an INT that a narrower type holds, which has as many of them.
     */
    private static boolean hasNarrowValues(FunctionExpression call) {
        final int type = ColumnType.tagOf(call.argumentAt(0).getDataType());
        return switch (call.getOverload().getAggregateLowering()) {
            // the sketch of a SHORT takes less memory than the set of its values
            case APPROX_COUNT_DISTINCT -> type == ColumnType.BYTE;
            case COUNT_DISTINCT -> type == ColumnType.BYTE || type == ColumnType.SHORT;
            case null, default -> false;
        };
    }

    /**
     * Whether the keys of {@code symbol}, a SYMBOL over rows of {@code input}, which {@code schema} describes, are those of a
     * table's column.
     */
    private static boolean isStaticSymbol(BoundExpression symbol, OutputSchema schema, RecordMetadata input) {
        if (symbol instanceof ColumnExpression column) {
            final int index = schema.getColumnIndexById(column.getColumnId());
            return index >= 0 && !column.isCast() && ColumnType.isSymbol(input.getColumnType(index)) && input.isSymbolTableStatic(index);
        }
        return symbol instanceof FunctionExpression function && function.isSymbolTableStatic();
    }

    /**
     * Whether the sum of {@code arg} over {@code input} never overflows 256 bits on any row order:
     * its values have at most {@link #EXACT_WIDE_SUM_DIGITS} digits and a group has fewer than 2^63 rows.
     */
    public static boolean isExactWideSum(BoundExpression arg, @Nullable LogicalPlan input) {
        final int digits = DecimalDigits.of(input, arg);
        return digits >= 0 && digits <= EXACT_WIDE_SUM_DIGITS;
    }

    /**
     * Whether the sum that {@code call}, a sum or an average of a DECIMAL256 over the output of {@code input}, keeps
     * never passes the 256 bits where it fails at a row that depends on the rows' order: its argument's values have at
     * most {@link #EXACT_WIDE_SUM_DIGITS} digits, see {@link DecimalDigits#of}, and a group has fewer than 2^63 rows.
     */
    private static boolean isExactWideSum(FunctionExpression call, @Nullable LogicalPlan input) {
        return isExactWideSum(call.argumentAt(0), input);
    }

    /**
     * The physical type of the values of argument {@code index} that a call's kernel reads: the type the overload
     * declares for it, which the argument converts to as a getter of that type reads it; a GEOHASH argument keeps its
     * own width, a DECIMAL its width and scale, and an array its element type and dimensions.
     */
    static int argumentType(FunctionExpression call, int index) {
        if (call.getArgumentCount() <= index) {
            return ColumnType.UNDEFINED;
        }
        final int argType = call.getOverload().getArgTypeWithFlags(index);
        if (FunctionFactoryDescriptor.isArray(argType)) {
            return call.argumentAt(index).getDataType();
        }
        final int declared = FunctionFactoryDescriptor.toTypeTag(argType);
        return switch (declared) {
            case ColumnType.GEOHASH -> ColumnType.tagOf(call.argumentAt(index).getDataType());
            case ColumnType.DECIMAL -> call.argumentAt(index).getDataType();
            case ColumnType.INT ->
                    hasNarrowValues(call) ? ColumnType.tagOf(call.argumentAt(index).getDataType()) : declared;
            default -> declared;
        };
    }

    /**
     * Whether {@code call} limits the total bytes of its text results across groups, as legacy's string_agg() over
     * STRING does.
     */
    public static boolean limitsTexts(FunctionExpression call) {
        final FunctionExpression base = call.withoutAggregateFilters();
        return base.getOverload().getAggregateLowering() == AggregateLowering.Family.STRING_AGG
                && ColumnType.tagOf(argumentType(base, 0)) == ColumnType.STRING;
    }

    /**
     * Whether any call of {@code calls} {@link #limitsTexts(FunctionExpression) limits its texts}.
     */
    public static boolean limitsTexts(ObjList<FunctionExpression> calls) {
        for (int i = 0, n = calls.size(); i < n; i++) {
            if (limitsTexts(calls.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the states of {@code call}, a call of a kernel, merge only where the rows of one follow all rows of the
     * other, as they keep the ends of a sequence of rows.
     */
    public static boolean mergesInOrder(FunctionExpression call) {
        return switch (call.withoutAggregateFilters().getOverload().getAggregateLowering()) {
            case HAVERSINE_DIST_DEG, IS_ORDERED -> true;
            case null, default -> false;
        };
    }

    /**
     * Whether a read computes the result of {@code call} from all values of the group, or from a table of them, so that it
     * costs far more than to read the result again.
     */
    public static boolean readsAllValues(FunctionExpression call) {
        return switch (call.withoutAggregateFilters().getOverload().getAggregateLowering()) {
            case APPROX_COUNT_DISTINCT, APPROX_MEDIAN, APPROX_PERCENTILE, MODE, PERCENTILE_CONT, PERCENTILE_DISC,
                 SPARKLINE, STRING_AGG,
                 STRING_DISTINCT_AGG -> true;
            case null, default -> false;
        };
    }

    /**
     * Whether the kernel of a call of {@code calls} reads the order token of each row, which tells the rows of a group
     * apart by their places, so that they may arrive in any order.
     */
    public static boolean readsTokens(ObjList<FunctionExpression> calls) {
        for (int i = 0, n = calls.size(); i < n; i++) {
            final FunctionExpression call = calls.getQuick(i).withoutAggregateFilters();
            final boolean readsTokens = switch (call.getOverload().getAggregateLowering()) {
                case ARG_MAX, ARG_MIN, ARRAY_AGG, ARRAY_ELEM_AVG, ARRAY_ELEM_MAX, ARRAY_ELEM_MIN, ARRAY_ELEM_SUM, FIRST,
                     FIRST_NOT_NULL, LAST,
                     LAST_NOT_NULL, SPARKLINE, STRING_AGG, STRING_DISTINCT_AGG, TWAP -> true;
                case MODE -> ColumnType.tagOf(argumentType(call, 0)) != ColumnType.BOOLEAN;
                case null, default -> false;
            };
            if (readsTokens) {
                return true;
            }
        }
        return false;
    }

    /**
     * {@code call} without its FILTERs. The batch engine computes aggregates by its own kernels alone, so it refuses the
     * function of an extension, which names no family of theirs, see {@link AggregateLowering}.
     */
    public static FunctionExpression withKernel(FunctionExpression call) throws SqlException {
        final FunctionExpression base = call.withoutAggregateFilters();
        if (base.getOverload().getAggregateLowering() == null) {
            throw SqlException.$(call.getPosition(), "the batch engine has no kernel for the aggregate function ").put(base.getSignature());
        }
        return base;
    }

    /**
     * {@code call}, one whose state a linear fill interpolates, see {@link Interpolation#STATE}, as a call that returns the
     * state of a group, a BINARY, in place of its result.
     */
    static FunctionExpression withState(FunctionExpression call) {
        assert interpolation(call) == Interpolation.STATE;
        return new FunctionExpression().of(call.getOverload(), call.getArguments(), call.getArgumentPositions(), ColumnType.BINARY,
                call.getFunctionFlags(), call.getPosition());
    }

    /**
     * A call of {@code family} without constants that shape it.
     */
    private static AggregateCall unshaped(AggregateLowering.Family family, IntList argumentTypes, int resultType, int position) {
        LongList params = null;
        if (argumentTypes.size() > 0 && ColumnType.isDecimal(argumentTypes.getQuick(0))) {
            // the results of a decimal sum and average may fail
            params = new LongList(new long[]{position});
        }
        return new AggregateCall(family, argumentTypes, resultType, params, position);
    }

    /**
     * The {@code call} that the constants {@code params} shape, whose failed update points at {@code position}.
     */
    private static AggregateCall shaped(FunctionExpression call, int position, long... params) {
        return new AggregateCall(call.getOverload().getAggregateLowering(), argumentTypes(call, null), call.getDataType(), new LongList(params), position);
    }

    /**
     * The physical types of the arguments that the kernel of {@code call} reads per row, the first ones of the call, over
     * the rows of {@code rows}, null where no plan tells about them: a kernel whose result has a type of its own reads
     * computed decimals in the width that their digits need, see {@link #valueType}.
     */
    public static IntList argumentTypes(FunctionExpression call, @Nullable LogicalPlan rows) {
        final int count = switch (call.getOverload().getAggregateLowering()) {
            case COUNT_STAR, GROUPING -> 0;
            // the geomean of a constant only counts the rows of its group
            case GEOMEAN -> (call.argumentAt(0).getFunctionFlags() & BoundExpression.CONSTANT) != 0 ? 0 : 1;
            case ARG_MAX, ARG_MIN, CORR, COVAR_POP, COVAR_SAMP, REGR_INTERCEPT, REGR_R2, REGR_SLOPE, TWAP, VWAP,
                 WEIGHTED_AVG, WEIGHTED_STDDEV_FREQ,
                 WEIGHTED_STDDEV_REL -> 2;
            case HAVERSINE_DIST_DEG -> 3;
            default -> 1;
        };
        final IntList types = new IntList(count);
        for (int i = 0; i < count; i++) {
            types.add(argumentType(call, i));
        }
        switch (call.getOverload().getAggregateLowering()) {
            case AVG, AVG_RESCALE, MAX, MIN, SUM -> types.setQuick(0, valueType(call, rows));
        }
        return types;
    }

    /**
     * The physical type in which the kernel of {@code call} reads its first argument over the rows of {@code input}, null
     * where no plan tells about them: {@link #argumentType}, or, for a DECIMAL that a batch computes, the narrower DECIMAL
     * of 64 or 128 bits that holds the digits of its values, see {@link DecimalDigits#of}, in which the batch computes it,
     * too: the type of a product has 256 bits whatever its operands hold. A column stays in the storage it has.
     */
    private static int valueType(FunctionExpression call, @Nullable LogicalPlan input) {
        final int type = argumentType(call, 0);
        final BoundExpression value = call.argumentAt(0);
        if (!ColumnType.isDecimal(type) || value instanceof ColumnExpression) {
            return type;
        }
        final int scale = ColumnType.getDecimalScale(type);
        final int valueDigits = DecimalDigits.of(input, value);
        if (valueDigits < 0) {
            return type;
        }
        final int digits = Math.max(valueDigits, scale);
        final int tag = digits <= Decimals.getDecimalTagPrecision(ColumnType.DECIMAL64) ? ColumnType.DECIMAL64 : ColumnType.DECIMAL128;
        // the tags of the decimals ascend with their widths
        return digits <= Decimals.getDecimalTagPrecision(tag) && tag < ColumnType.tagOf(type)
                ? ColumnType.getDecimalType(tag, Math.max(digits, 1), scale) : type;
    }

    /**
     * The bits of the constant argument {@code index} of {@code call} in the type its overload declares, see
     * {@link FixedBits#read}, which a function over {@code input} reads once: a bind variable reads the value of the
     * execution.
     */
    private static long constant(FunctionExpression call, int index, OutputSchema schema, RecordMetadata input, FunctionInstantiator instantiator,
                                 SqlExecutionContext context) throws SqlException {
        final Function constant = instantiator.instantiateBatchExpression(call.argumentAt(index), schema, input, context, null);
        try {
            constant.init(null, context);
            return FixedBits.read(constant, null, FunctionFactoryDescriptor.toTypeTag(call.getOverload().getArgTypeWithFlags(index)));
        } finally {
            Misc.free(constant);
        }
    }

    /**
     * The precision of the histograms of an approx_percentile() or approx_median() call: its constant last argument,
     * which legacy's factory validated as the binder built the call's function, or the default.
     */
    private static int histogramPrecision(FunctionExpression call, OutputSchema schema, RecordMetadata input,
                                          FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        final int index = call.getOverload().getAggregateLowering() == AggregateLowering.Family.APPROX_MEDIAN ? 1 : 2;
        return call.getArgumentCount() > index
                ? (int) constant(call, index, schema, input, instantiator, context)
                : ApproxPercentileLongGroupByDefaultFunctionFactory.DEFAULT_PRECISION;
    }

    /**
     * The precision of an approx_count_distinct() call: its constant second argument, which legacy's factory validated
     * as the binder built the call's function, or the default, which an IPv4 argument keeps, as legacy's function does.
     */
    private static int precision(FunctionExpression call, OutputSchema schema, RecordMetadata input, FunctionInstantiator instantiator,
                                 SqlExecutionContext context) throws SqlException {
        return call.getArgumentCount() < 2 || ColumnType.tagOf(argumentType(call, 0)) == ColumnType.IPv4
                ? HyperLogLog.DEFAULT_PRECISION : (int) constant(call, 1, schema, input, instantiator, context);
    }

    /**
     * How a FILL(LINEAR) interpolates a call in a gap: through the results of the buckets around the gap
     * ({@link #RESULT}), through their states ({@link #STATE}), or not at all, which fails the fill ({@link #NONE}).
     */
    enum Interpolation {
        NONE,
        RESULT,
        STATE
    }
}
