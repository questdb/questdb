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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.FilteredAggregateFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.batch.kernel.AggregateKernels;
import io.questdb.griffin.engine.functions.constants.DoubleConstant;
import io.questdb.griffin.engine.functions.groupby.ApproxPercentileLongGroupByDefaultFunctionFactory;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.hyperloglog.HyperLogLog;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.Decimals;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The routing table of the aggregate families: the kernel a bound aggregate call binds and how the partial states of
 * its family merge, each an exhaustive switch over {@link AggregateLowering.Family}. An extension may supply its own
 * kernel. An aggregation uses kernels when every call has one, see
 * {@link #isRouted}.
 */
public final class BatchAggregateCompiler {
    // the most digits of the values of a DECIMAL256 sum that fewer than 2^63 rows add up within 256 bits: a value has
    // fewer than 10^57 in magnitude, and 10^57 * 2^63 < 2^255
    private static final int EXACT_WIDE_SUM_DIGITS = 57;
    // the digits of the largest count of the rows of a group, below 2^63
    private static final int GROUP_COUNT_DIGITS = 19;

    private BatchAggregateCompiler() {
    }

    /**
     * The approx_percentile() or approx_median() kernel over values of {@code argumentType}, a LONG or a DOUBLE, in
     * histograms of {@code precision} significant digits, which {@code allocator} holds, at {@code percentile}, a
     * DOUBLE or an array of them, which the kernel takes, the argument at {@code percentilePosition} of the call at
     * {@code position}: the kernel {@link #compile} binds to such a call, which tests compare with legacy's functions
     * called directly.
     */
    public static AggregateKernel approxPercentile(int argumentType, Function percentile, int percentilePosition, int precision, int position,
                                                   GroupByAllocator allocator) {
        return AggregatePercentileKernels.approxPercentile(argumentType, new AggregatePercentileKernels.Percentiles(percentile, percentilePosition),
                precision, position, allocator);
    }

    /**
     * The kernel of {@code family} over values of variable size of {@code valueType}, whose copies {@code allocator}
     * holds: first(), last() or a _not_null form over a STRING, a VARCHAR or an array, or arg_max() or arg_min() of a
     * VARCHAR at the extreme of a key of {@code keyType}; the kernel {@link #compile} binds to such a call, which tests
     * compare with legacy's functions called directly.
     */
    public static AggregateKernel ordered(AggregateLowering.Family family, int valueType, int keyType, GroupByAllocator allocator) {
        return AggregateOrderedKernels.of(family, valueType, keyType, allocator);
    }

    /**
     * The kernel of {@code call}, a call of a routed overload of {@code plan}, or of a WINDOW JOIN when null, over rows of
     * {@code input}, which {@code schema} describes, whose variable-size state, if any, {@code heap} holds. A constant
     * argument of geomean() finishes as the constant, as the legacy function does, which reads it once, as a function
     * over {@code input}; so do the constant arguments that shape a kernel, such as a precision or a delimiter. A
     * GROUPING() call takes the bitmask of each grouping set of the plan.
     */
    static AggregateKernel compile(FunctionExpression call, @Nullable GroupingPlan plan, OutputSchema schema, RecordMetadata input,
                                   FunctionInstantiator instantiator, SqlExecutionContext context, StateHeap heap) throws SqlException {
        final FunctionFactoryDescriptor overload = call.getOverload();
        final AggregateLowering.Family family = overload.getAggregateLowering();
        if (family == null && overload.getImplementation() instanceof AggregateKernelFactory extension) {
            return extension.newAggregateKernel(call, argument -> BatchExpression.recordFunction(argument, schema, input, instantiator, context, null),
                    heap.allocator());
        }
        assert family != null : call.getSignature();
        final int type = argumentType(call, 0);
        final CairoConfiguration configuration = context.getCairoEngine().getConfiguration();
        return switch (family) {
            case APPROX_COUNT_DISTINCT -> AggregateSetKernels.approxCountDistinct(type, precision(call, schema, input, instantiator, context), heap);
            case APPROX_MEDIAN -> approxPercentile(type, DoubleConstant.newInstance(0.5), call.getPosition(), histogramPrecision(call), call.getPosition(),
                    heap.allocator());
            case APPROX_PERCENTILE -> approxPercentile(type, BatchExpression.recordFunction(call.argumentAt(1), schema, input, instantiator, context, null),
                    call.argumentAt(1).getPosition(), histogramPrecision(call), call.getPosition(), heap.allocator());
            case ARG_MAX, ARG_MIN -> ColumnType.tagOf(type) == ColumnType.VARCHAR
                    ? ordered(family, type, argumentType(call, 1), heap.allocator())
                    : kernel(family, type, argumentType(call, 1));
            case ARRAY_AGG -> AggregateSequenceKernels.arrayAgg(call.argumentAt(0).getDataType(), configuration, heap);
            case ARRAY_ELEM_AVG, ARRAY_ELEM_MAX, ARRAY_ELEM_MIN, ARRAY_ELEM_SUM ->
                    AggregateSequenceKernels.arrayElem(family, call.argumentAt(0).getDataType(), configuration, heap);
            case AVG, AVG_RESCALE, SUM -> kernel(family, type, call.getDataType(), call.getPosition());
            case BIT_AND, BIT_OR, BIT_XOR, BOOL_AND, BOOL_OR, CORR, COUNT, COUNT_STAR, COVAR_POP, COVAR_SAMP, HAVERSINE_DIST_DEG, IS_ORDERED,
                 KSUM, KURTOSIS_POP, KURTOSIS_SAMP, NSUM, REGR_INTERCEPT, REGR_R2, REGR_SLOPE, SKEWNESS_POP, SKEWNESS_SAMP, STDDEV_POP,
                 STDDEV_SAMP, VAR_POP, VAR_SAMP, VWAP, WEIGHTED_AVG, WEIGHTED_STDDEV_FREQ, WEIGHTED_STDDEV_REL -> kernel(family, type);
            case COUNT_DISTINCT -> AggregateSetKernels.countDistinct(type, configuration, heap);
            // a value of variable size is copied into the heap, an array in its own type
            case FIRST, FIRST_NOT_NULL, LAST, LAST_NOT_NULL -> isText(type) || ColumnType.isArray(type)
                    ? ordered(family, type, ColumnType.UNDEFINED, heap.allocator())
                    : kernel(family, type);
            case GEOMEAN -> (call.argumentAt(0).getFunctionFlags() & BoundExpression.CONSTANT) != 0
                    ? new GeomeanConstant(Double.longBitsToDouble(constant(call, 0, schema, input, instantiator, context)))
                    : kernel(family, type);
            // GROUPING() reads the grouping sets of its aggregation, which a SAMPLE BY and a WINDOW JOIN have none of
            case GROUPING -> grouping((AggregatePlan) plan, call);
            case MAX -> isText(type) ? AggregateSetKernels.maxText(type, heap) : kernel(family, type);
            case MIN -> isText(type) ? AggregateSetKernels.minText(type, heap) : kernel(family, type);
            case MODE -> AggregateSetKernels.mode(type, configuration, heap);
            case PERCENTILE_CONT, PERCENTILE_DISC -> AggregatePercentileKernels.percentile(family == AggregateLowering.Family.PERCENTILE_CONT, type,
                    percentiles(call, schema, input, instantiator, context), heap);
            case SPARKLINE -> call.getArgumentCount() == 1
                    ? AggregateSequenceKernels.sparkline(Double.NaN, Double.NaN, false, 0, call.argumentAt(0).getPosition(), -1, configuration, heap)
                    : AggregateSequenceKernels.sparkline(Double.longBitsToDouble(constant(call, 1, schema, input, instantiator, context)),
                    Double.longBitsToDouble(constant(call, 2, schema, input, instantiator, context)), true, (int) constant(call, 3, schema, input, instantiator, context),
                    call.argumentAt(0).getPosition(), call.argumentAt(3).getPosition(), configuration, heap);
            case STRING_AGG -> AggregateSequenceKernels.stringAgg(type, (char) constant(call, 1, schema, input, instantiator, context), call.argumentAt(0).getPosition(),
                    configuration, heap);
            case STRING_DISTINCT_AGG -> AggregateSetKernels.stringDistinctAgg(type, (char) constant(call, 1, schema, input, instantiator, context),
                    configuration, heap);
            case TWAP -> AggregateSequenceKernels.twap(call.argumentAt(1).getDataType(), heap);
        };
    }

    /**
     * Whether the merge of partial states of {@code calls} compares the order of their rows: a call whose family merges
     * by token, see {@link MergeRule#BY_TOKEN}, or whose legacy function takes a value by its place in the table. The
     * partial states of a parallel aggregation of such calls order their rows by the ids the scan gives them.
     */
    static boolean comparesRowOrder(ObjList<FunctionExpression> calls) {
        for (int i = 0, n = calls.size(); i < n; i++) {
            final FunctionExpression call = calls.getQuick(i);
            if (call.getOverload().getOrderDependence() == FunctionFactory.OrderDependence.TABLE_ORDER || mergeRule(call, null) == MergeRule.BY_TOKEN) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the aggregate of {@code plan} reads no column of its rows: it has a single group, and every call is a
     * {@code count(*)} without a filter, whose kernel counts the rows of a batch from their number alone, so that the
     * aggregate need not read an input that reports its size.
     */
    static boolean isRowCountOnly(AggregatePlan plan) {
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

    /** Whether every call declares a family or supplies its own aggregate kernel. */
    static boolean isRouted(ObjList<FunctionExpression> calls) {
        for (int i = 0, n = calls.size(); i < n; i++) {
            FunctionFactoryDescriptor overload = calls.getQuick(i).getOverload();
            while (overload.getImplementation() instanceof FilteredAggregateFactory filter) {
                overload = filter.getBase();
            }
            if (overload.getAggregateLowering() == null && !(overload.getImplementation() instanceof AggregateKernelFactory)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether a key or an argument that {@code plan} computes is one that a batch cannot compute ahead of the updates of
     * its groups: it waits for WAL progress, which legacy waits for at the row that reads it, or draws random values,
     * whose sequence follows the order in which legacy computes the keys and the arguments of each row and the rows at
     * which it reads them, or is a key that may read another value for a row the second time: a batch reads the keys
     * of its rows again when a growing map moves their groups, see {@link GroupStore.KeyedGroups}, and a
     * non-deterministic value that is not stable within the execution, such as systimestamp()'s or
     * timestamp_sequence()'s, may give the row another key then; or is such a value in an argument of a SAMPLE BY,
     * whose arguments restart at every bucket, as legacy's do, so that a sequence counts from its start in each bucket.
     * The aggregation then computes them for one row at a time, see {@link AggregateRowUpdate}, which reads a row's key
     * once and restarts the arguments.
     */
    static boolean readsRowByRow(GroupingPlan plan) {
        if (readsArgumentsByRow(plan.getAggregates(), plan, plan.getChild()) && argumentOrder(plan) == AggregateArguments.Order.COLUMN) {
            return true;
        }
        final ObjList<BoundExpression> keys = plan.getGroupingExpressions();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final BoundExpression key = keys.getQuick(i);
            if (!LogicalPlans.isColumnKey(plan, key) && (!isComputedAhead(key) || key.isVolatile())) {
                return true;
            }
        }
        return false;
    }

    /**
     * The kernel of a call of {@code family} at {@code position} over an argument of the physical type
     * {@code argumentType}, a type the family's signatures accept, whose result has the type {@code resultType}. The
     * kernels of avg() over a DECIMAL and of the sum of a DECIMAL256 belong to their call, whose scales they divide at
     * and whose position their errors carry; the others depend on the argument's type alone, see
     * {@link #kernel(AggregateLowering.Family, int)}.
     */
    public static AggregateKernel kernel(AggregateLowering.Family family, int argumentType, int resultType, int position) {
        if (family == AggregateLowering.Family.AVG_RESCALE || (family == AggregateLowering.Family.AVG && ColumnType.isDecimal(argumentType))) {
            return AggregateDecimalKernels.avg(argumentType, resultType, family == AggregateLowering.Family.AVG_RESCALE, position);
        }
        if (family == AggregateLowering.Family.SUM && ColumnType.tagOf(argumentType) == ColumnType.DECIMAL256) {
            return AggregateDecimalKernels.sum256(position);
        }
        return kernel(family, argumentType);
    }

    /**
     * The kernel of {@code family} over an argument of the physical type {@code argumentType}, a type the family's
     * signatures accept, of a family whose kernel depends on that type alone and holds no state of its own: the kernel
     * of a family whose state grows with the values of a group binds its aggregation's heap, see {@link #compile}.
     */
    public static AggregateKernel kernel(AggregateLowering.Family family, int argumentType) {
        return kernel(family, argumentType, ColumnType.UNDEFINED);
    }

    /**
     * The kernel of {@code family} over arguments of the physical types {@code argumentType} and, for a family of two
     * arguments, {@code secondArgumentType}, types the family's signatures accept.
     */
    public static AggregateKernel kernel(AggregateLowering.Family family, int argumentType, int secondArgumentType) {
        final int tag = ColumnType.tagOf(argumentType);
        return switch (family) {
            case APPROX_COUNT_DISTINCT, APPROX_MEDIAN, APPROX_PERCENTILE, ARRAY_AGG, ARRAY_ELEM_AVG, ARRAY_ELEM_MAX, ARRAY_ELEM_MIN, ARRAY_ELEM_SUM,
                 COUNT_DISTINCT, MODE, PERCENTILE_CONT, PERCENTILE_DISC, SPARKLINE, STRING_AGG, STRING_DISTINCT_AGG, TWAP ->
                    throw new AssertionError(family + " binds the heap of its aggregation");
            case GROUPING -> throw new AssertionError("a GROUPING() kernel takes the grouping sets of its aggregation, see compile()");
            case AVG_RESCALE -> throw bindsCall(family, argumentType);
            case ARG_MAX -> switch (tag) {
                case ColumnType.CHAR -> switch (ColumnType.tagOf(secondArgumentType)) {
                    case ColumnType.DOUBLE -> AggregateKernels.ArgMaxCharDouble;
                    case ColumnType.LONG -> AggregateKernels.ArgMaxCharLong;
                    case ColumnType.TIMESTAMP -> AggregateKernels.ArgMaxCharTimestamp;
                    default -> throw unreachable(family, secondArgumentType);
                };
                case ColumnType.DOUBLE -> switch (ColumnType.tagOf(secondArgumentType)) {
                    case ColumnType.DOUBLE -> AggregateKernels.ArgMaxDoubleDouble;
                    case ColumnType.LONG -> AggregateKernels.ArgMaxDoubleLong;
                    case ColumnType.TIMESTAMP -> AggregateKernels.ArgMaxDoubleTimestamp;
                    default -> throw unreachable(family, secondArgumentType);
                };
                case ColumnType.LONG -> switch (ColumnType.tagOf(secondArgumentType)) {
                    case ColumnType.DOUBLE -> AggregateKernels.ArgMaxLongDouble;
                    case ColumnType.TIMESTAMP -> AggregateKernels.ArgMaxLongTimestamp;
                    default -> throw unreachable(family, secondArgumentType);
                };
                case ColumnType.TIMESTAMP -> switch (ColumnType.tagOf(secondArgumentType)) {
                    case ColumnType.DOUBLE -> AggregateKernels.ArgMaxTimestampDouble;
                    case ColumnType.LONG -> AggregateKernels.ArgMaxTimestampLong;
                    case ColumnType.UUID -> AggregateKernels.ArgMaxTimestampUuid;
                    default -> throw unreachable(family, secondArgumentType);
                };
                case ColumnType.UUID -> switch (ColumnType.tagOf(secondArgumentType)) {
                    case ColumnType.TIMESTAMP -> AggregateKernels.ArgMaxUuidTimestamp;
                    default -> throw unreachable(family, secondArgumentType);
                };
                default -> throw unreachable(family, argumentType);
            };
            case ARG_MIN -> switch (tag) {
                case ColumnType.CHAR -> switch (ColumnType.tagOf(secondArgumentType)) {
                    case ColumnType.DOUBLE -> AggregateKernels.ArgMinCharDouble;
                    case ColumnType.LONG -> AggregateKernels.ArgMinCharLong;
                    case ColumnType.TIMESTAMP -> AggregateKernels.ArgMinCharTimestamp;
                    default -> throw unreachable(family, secondArgumentType);
                };
                case ColumnType.DOUBLE -> switch (ColumnType.tagOf(secondArgumentType)) {
                    case ColumnType.DOUBLE -> AggregateKernels.ArgMinDoubleDouble;
                    case ColumnType.LONG -> AggregateKernels.ArgMinDoubleLong;
                    case ColumnType.TIMESTAMP -> AggregateKernels.ArgMinDoubleTimestamp;
                    default -> throw unreachable(family, secondArgumentType);
                };
                case ColumnType.LONG -> switch (ColumnType.tagOf(secondArgumentType)) {
                    case ColumnType.DOUBLE -> AggregateKernels.ArgMinLongDouble;
                    case ColumnType.TIMESTAMP -> AggregateKernels.ArgMinLongTimestamp;
                    default -> throw unreachable(family, secondArgumentType);
                };
                case ColumnType.TIMESTAMP -> switch (ColumnType.tagOf(secondArgumentType)) {
                    case ColumnType.DOUBLE -> AggregateKernels.ArgMinTimestampDouble;
                    case ColumnType.LONG -> AggregateKernels.ArgMinTimestampLong;
                    case ColumnType.UUID -> AggregateKernels.ArgMinTimestampUuid;
                    default -> throw unreachable(family, secondArgumentType);
                };
                case ColumnType.UUID -> switch (ColumnType.tagOf(secondArgumentType)) {
                    case ColumnType.TIMESTAMP -> AggregateKernels.ArgMinUuidTimestamp;
                    default -> throw unreachable(family, secondArgumentType);
                };
                default -> throw unreachable(family, argumentType);
            };
            case AVG -> switch (tag) {
                case ColumnType.BOOLEAN -> AggregateKernels.AvgBoolean;
                case ColumnType.DOUBLE -> AggregateKernels.AvgDouble;
                case ColumnType.INT -> AggregateKernels.AvgInt;
                case ColumnType.LONG -> AggregateKernels.AvgLong;
                case ColumnType.SHORT -> AggregateKernels.AvgShort;
                case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64, ColumnType.DECIMAL128,
                     ColumnType.DECIMAL256 -> throw bindsCall(family, argumentType);
                default -> throw unreachable(family, argumentType);
            };
            case BIT_AND -> switch (tag) {
                case ColumnType.BYTE -> AggregateKernels.BitAndByte;
                case ColumnType.SHORT -> AggregateKernels.BitAndShort;
                case ColumnType.INT -> AggregateKernels.BitAndInt;
                case ColumnType.LONG -> AggregateKernels.BitAndLong;
                default -> throw unreachable(family, argumentType);
            };
            case BIT_OR -> switch (tag) {
                case ColumnType.BYTE -> AggregateKernels.BitOrByte;
                case ColumnType.SHORT -> AggregateKernels.BitOrShort;
                case ColumnType.INT -> AggregateKernels.BitOrInt;
                case ColumnType.LONG -> AggregateKernels.BitOrLong;
                default -> throw unreachable(family, argumentType);
            };
            case BIT_XOR -> switch (tag) {
                case ColumnType.BYTE -> AggregateKernels.BitXorByte;
                case ColumnType.SHORT -> AggregateKernels.BitXorShort;
                case ColumnType.INT -> AggregateKernels.BitXorInt;
                case ColumnType.LONG -> AggregateKernels.BitXorLong;
                default -> throw unreachable(family, argumentType);
            };
            case BOOL_AND -> AggregateKernels.BoolAnd;
            case BOOL_OR -> AggregateKernels.BoolOr;
            case COUNT -> switch (tag) {
                case ColumnType.DOUBLE -> AggregateKernels.CountDouble;
                case ColumnType.FLOAT -> AggregateKernels.CountFloat;
                case ColumnType.GEOBYTE -> AggregateKernels.CountGeoByte;
                case ColumnType.GEOSHORT -> AggregateKernels.CountGeoShort;
                case ColumnType.GEOINT -> AggregateKernels.CountGeoInt;
                case ColumnType.GEOLONG -> AggregateKernels.CountGeoLong;
                case ColumnType.INT -> AggregateKernels.CountInt;
                case ColumnType.IPv4 -> AggregateKernels.CountIPv4;
                case ColumnType.LONG -> AggregateKernels.CountLong;
                case ColumnType.DECIMAL8 -> AggregateWideKernels.CountDecimal8;
                case ColumnType.DECIMAL16 -> AggregateWideKernels.CountDecimal16;
                case ColumnType.DECIMAL32 -> AggregateWideKernels.CountDecimal32;
                case ColumnType.DECIMAL64 -> AggregateWideKernels.CountDecimal64;
                case ColumnType.DECIMAL128 -> AggregateWideKernels.CountDecimal128;
                case ColumnType.DECIMAL256 -> AggregateWideKernels.CountDecimal256;
                case ColumnType.LONG256 -> AggregateWideKernels.CountLong256;
                case ColumnType.STRING -> AggregateWideKernels.CountString;
                case ColumnType.SYMBOL -> AggregateWideKernels.CountSymbol;
                case ColumnType.UUID -> AggregateWideKernels.CountUuid;
                case ColumnType.VARCHAR -> AggregateWideKernels.CountVarchar;
                default -> throw unreachable(family, argumentType);
            };
            case CORR -> AggregateStatisticsKernels.Corr;
            case COUNT_STAR -> AggregateKernels.CountStar;
            case COVAR_POP -> AggregateStatisticsKernels.CovarPop;
            case COVAR_SAMP -> AggregateStatisticsKernels.CovarSamp;
            case FIRST -> switch (tag) {
                case ColumnType.BOOLEAN -> AggregateKernels.FirstBoolean;
                case ColumnType.BYTE -> AggregateKernels.FirstByte;
                case ColumnType.CHAR -> AggregateKernels.FirstChar;
                case ColumnType.DATE -> AggregateKernels.FirstDate;
                case ColumnType.DECIMAL8 -> AggregateKernels.FirstDecimal8;
                case ColumnType.DECIMAL16 -> AggregateKernels.FirstDecimal16;
                case ColumnType.DECIMAL32 -> AggregateKernels.FirstDecimal32;
                case ColumnType.DECIMAL64 -> AggregateKernels.FirstDecimal64;
                case ColumnType.DECIMAL128 -> AggregateKernels.FirstDecimal128;
                case ColumnType.DECIMAL256 -> AggregateKernels.FirstDecimal256;
                case ColumnType.DOUBLE -> AggregateKernels.FirstDouble;
                case ColumnType.FLOAT -> AggregateKernels.FirstFloat;
                case ColumnType.GEOBYTE -> AggregateKernels.FirstGeoByte;
                case ColumnType.GEOSHORT -> AggregateKernels.FirstGeoShort;
                case ColumnType.GEOINT -> AggregateKernels.FirstGeoInt;
                case ColumnType.GEOLONG -> AggregateKernels.FirstGeoLong;
                case ColumnType.INT -> AggregateKernels.FirstInt;
                case ColumnType.IPv4 -> AggregateKernels.FirstIPv4;
                case ColumnType.LONG -> AggregateKernels.FirstLong;
                case ColumnType.LONG256 -> AggregateKernels.FirstLong256;
                case ColumnType.SHORT -> AggregateKernels.FirstShort;
                case ColumnType.SYMBOL -> AggregateKernels.FirstSymbol;
                case ColumnType.TIMESTAMP -> AggregateKernels.FirstTimestamp;
                case ColumnType.UUID -> AggregateKernels.FirstUuid;
                default -> throw unreachable(family, argumentType);
            };
            case FIRST_NOT_NULL -> switch (tag) {
                case ColumnType.CHAR -> AggregateKernels.FirstNotNullChar;
                case ColumnType.DATE -> AggregateKernels.FirstNotNullDate;
                case ColumnType.DECIMAL8 -> AggregateKernels.FirstNotNullDecimal8;
                case ColumnType.DECIMAL16 -> AggregateKernels.FirstNotNullDecimal16;
                case ColumnType.DECIMAL32 -> AggregateKernels.FirstNotNullDecimal32;
                case ColumnType.DECIMAL64 -> AggregateKernels.FirstNotNullDecimal64;
                case ColumnType.DECIMAL128 -> AggregateKernels.FirstNotNullDecimal128;
                case ColumnType.DECIMAL256 -> AggregateKernels.FirstNotNullDecimal256;
                case ColumnType.DOUBLE -> AggregateKernels.FirstNotNullDouble;
                case ColumnType.FLOAT -> AggregateKernels.FirstNotNullFloat;
                case ColumnType.GEOBYTE -> AggregateKernels.FirstNotNullGeoByte;
                case ColumnType.GEOSHORT -> AggregateKernels.FirstNotNullGeoShort;
                case ColumnType.GEOINT -> AggregateKernels.FirstNotNullGeoInt;
                case ColumnType.GEOLONG -> AggregateKernels.FirstNotNullGeoLong;
                case ColumnType.INT -> AggregateKernels.FirstNotNullInt;
                case ColumnType.IPv4 -> AggregateKernels.FirstNotNullIPv4;
                case ColumnType.LONG -> AggregateKernels.FirstNotNullLong;
                case ColumnType.LONG256 -> AggregateKernels.FirstNotNullLong256;
                case ColumnType.SYMBOL -> AggregateKernels.FirstNotNullSymbol;
                case ColumnType.TIMESTAMP -> AggregateKernels.FirstNotNullTimestamp;
                case ColumnType.UUID -> AggregateKernels.FirstNotNullUuid;
                default -> throw unreachable(family, argumentType);
            };
            case GEOMEAN -> AggregateKernels.GeomeanDouble;
            case HAVERSINE_DIST_DEG -> AggregateStatisticsKernels.HaversineDistDeg;
            case IS_ORDERED -> tag == ColumnType.IPv4 ? AggregateSequenceKernels.IS_ORDERED_IPV4 : AggregateSequenceKernels.IS_ORDERED_LONG;
            case KSUM -> AggregateKernels.KSumDouble;
            case KURTOSIS_POP -> AggregateStatisticsKernels.KurtosisPop;
            case KURTOSIS_SAMP -> AggregateStatisticsKernels.KurtosisSamp;
            case LAST -> switch (tag) {
                case ColumnType.BOOLEAN -> AggregateKernels.LastBoolean;
                case ColumnType.BYTE -> AggregateKernels.LastByte;
                case ColumnType.CHAR -> AggregateKernels.LastChar;
                case ColumnType.DATE -> AggregateKernels.LastDate;
                case ColumnType.DECIMAL8 -> AggregateKernels.LastDecimal8;
                case ColumnType.DECIMAL16 -> AggregateKernels.LastDecimal16;
                case ColumnType.DECIMAL32 -> AggregateKernels.LastDecimal32;
                case ColumnType.DECIMAL64 -> AggregateKernels.LastDecimal64;
                case ColumnType.DECIMAL128 -> AggregateKernels.LastDecimal128;
                case ColumnType.DECIMAL256 -> AggregateKernels.LastDecimal256;
                case ColumnType.DOUBLE -> AggregateKernels.LastDouble;
                case ColumnType.FLOAT -> AggregateKernels.LastFloat;
                case ColumnType.GEOBYTE -> AggregateKernels.LastGeoByte;
                case ColumnType.GEOSHORT -> AggregateKernels.LastGeoShort;
                case ColumnType.GEOINT -> AggregateKernels.LastGeoInt;
                case ColumnType.GEOLONG -> AggregateKernels.LastGeoLong;
                case ColumnType.INT -> AggregateKernels.LastInt;
                case ColumnType.IPv4 -> AggregateKernels.LastIPv4;
                case ColumnType.LONG -> AggregateKernels.LastLong;
                case ColumnType.LONG256 -> AggregateKernels.LastLong256;
                case ColumnType.SHORT -> AggregateKernels.LastShort;
                case ColumnType.SYMBOL -> AggregateKernels.LastSymbol;
                case ColumnType.TIMESTAMP -> AggregateKernels.LastTimestamp;
                case ColumnType.UUID -> AggregateKernels.LastUuid;
                default -> throw unreachable(family, argumentType);
            };
            case LAST_NOT_NULL -> switch (tag) {
                case ColumnType.CHAR -> AggregateKernels.LastNotNullChar;
                case ColumnType.DATE -> AggregateKernels.LastNotNullDate;
                case ColumnType.DECIMAL8 -> AggregateKernels.LastNotNullDecimal8;
                case ColumnType.DECIMAL16 -> AggregateKernels.LastNotNullDecimal16;
                case ColumnType.DECIMAL32 -> AggregateKernels.LastNotNullDecimal32;
                case ColumnType.DECIMAL64 -> AggregateKernels.LastNotNullDecimal64;
                case ColumnType.DECIMAL128 -> AggregateKernels.LastNotNullDecimal128;
                case ColumnType.DECIMAL256 -> AggregateKernels.LastNotNullDecimal256;
                case ColumnType.DOUBLE -> AggregateKernels.LastNotNullDouble;
                case ColumnType.FLOAT -> AggregateKernels.LastNotNullFloat;
                case ColumnType.GEOBYTE -> AggregateKernels.LastNotNullGeoByte;
                case ColumnType.GEOSHORT -> AggregateKernels.LastNotNullGeoShort;
                case ColumnType.GEOINT -> AggregateKernels.LastNotNullGeoInt;
                case ColumnType.GEOLONG -> AggregateKernels.LastNotNullGeoLong;
                case ColumnType.INT -> AggregateKernels.LastNotNullInt;
                case ColumnType.IPv4 -> AggregateKernels.LastNotNullIPv4;
                case ColumnType.LONG -> AggregateKernels.LastNotNullLong;
                case ColumnType.LONG256 -> AggregateKernels.LastNotNullLong256;
                case ColumnType.SYMBOL -> AggregateKernels.LastNotNullSymbol;
                case ColumnType.TIMESTAMP -> AggregateKernels.LastNotNullTimestamp;
                case ColumnType.UUID -> AggregateKernels.LastNotNullUuid;
                default -> throw unreachable(family, argumentType);
            };
            case MAX -> switch (tag) {
                case ColumnType.BOOLEAN -> AggregateKernels.MaxBoolean;
                case ColumnType.CHAR -> AggregateKernels.MaxChar;
                case ColumnType.DATE -> AggregateKernels.MaxDate;
                case ColumnType.DOUBLE -> AggregateKernels.MaxDouble;
                case ColumnType.FLOAT -> AggregateKernels.MaxFloat;
                case ColumnType.INT -> AggregateKernels.MaxInt;
                case ColumnType.IPv4 -> AggregateKernels.MaxIPv4;
                case ColumnType.LONG -> AggregateKernels.MaxLong;
                case ColumnType.SHORT -> AggregateKernels.MaxShort;
                case ColumnType.TIMESTAMP -> AggregateKernels.MaxTimestamp;
                case ColumnType.DECIMAL8 -> AggregateDecimalKernels.MAX_DECIMAL8;
                case ColumnType.DECIMAL16 -> AggregateDecimalKernels.MAX_DECIMAL16;
                case ColumnType.DECIMAL32 -> AggregateDecimalKernels.MAX_DECIMAL32;
                case ColumnType.DECIMAL64 -> AggregateDecimalKernels.MAX_DECIMAL64;
                case ColumnType.DECIMAL128 -> AggregateDecimalKernels.MAX_DECIMAL128;
                case ColumnType.DECIMAL256 -> AggregateDecimalKernels.MAX_DECIMAL256;
                default -> throw unreachable(family, argumentType);
            };
            case MIN -> switch (tag) {
                case ColumnType.BOOLEAN -> AggregateKernels.MinBoolean;
                case ColumnType.CHAR -> AggregateKernels.MinChar;
                case ColumnType.DATE -> AggregateKernels.MinDate;
                case ColumnType.DOUBLE -> AggregateKernels.MinDouble;
                case ColumnType.FLOAT -> AggregateKernels.MinFloat;
                case ColumnType.INT -> AggregateKernels.MinInt;
                case ColumnType.IPv4 -> AggregateKernels.MinIPv4;
                case ColumnType.LONG -> AggregateKernels.MinLong;
                case ColumnType.SHORT -> AggregateKernels.MinShort;
                case ColumnType.TIMESTAMP -> AggregateKernels.MinTimestamp;
                case ColumnType.DECIMAL8 -> AggregateDecimalKernels.MIN_DECIMAL8;
                case ColumnType.DECIMAL16 -> AggregateDecimalKernels.MIN_DECIMAL16;
                case ColumnType.DECIMAL32 -> AggregateDecimalKernels.MIN_DECIMAL32;
                case ColumnType.DECIMAL64 -> AggregateDecimalKernels.MIN_DECIMAL64;
                case ColumnType.DECIMAL128 -> AggregateDecimalKernels.MIN_DECIMAL128;
                case ColumnType.DECIMAL256 -> AggregateDecimalKernels.MIN_DECIMAL256;
                default -> throw unreachable(family, argumentType);
            };
            case NSUM -> AggregateKernels.NSumDouble;
            case REGR_INTERCEPT -> AggregateStatisticsKernels.RegrIntercept;
            case REGR_R2 -> AggregateStatisticsKernels.RegrR2;
            case REGR_SLOPE -> AggregateStatisticsKernels.RegrSlope;
            case SKEWNESS_POP -> AggregateStatisticsKernels.SkewnessPop;
            case SKEWNESS_SAMP -> AggregateStatisticsKernels.SkewnessSamp;
            case STDDEV_POP -> AggregateStatisticsKernels.StdDevPop;
            case STDDEV_SAMP -> AggregateStatisticsKernels.StdDevSamp;
            case SUM -> switch (tag) {
                case ColumnType.DOUBLE -> AggregateKernels.SumDouble;
                case ColumnType.FLOAT -> AggregateKernels.SumFloat;
                case ColumnType.INT -> AggregateKernels.SumInt;
                case ColumnType.LONG -> AggregateKernels.SumLong;
                case ColumnType.SHORT -> AggregateKernels.SumShort;
                case ColumnType.DECIMAL8 -> AggregateDecimalKernels.SUM_DECIMAL8;
                case ColumnType.DECIMAL16 -> AggregateDecimalKernels.SUM_DECIMAL16;
                case ColumnType.DECIMAL32 -> AggregateDecimalKernels.SUM_DECIMAL32;
                case ColumnType.DECIMAL64 -> AggregateDecimalKernels.SUM_DECIMAL64;
                case ColumnType.DECIMAL128 -> AggregateDecimalKernels.SUM_DECIMAL128;
                case ColumnType.DECIMAL256 -> throw bindsCall(family, argumentType);
                case ColumnType.LONG256 -> AggregateWideKernels.SumLong256;
                default -> throw unreachable(family, argumentType);
            };
            case VAR_POP -> AggregateStatisticsKernels.VarPop;
            case VAR_SAMP -> AggregateStatisticsKernels.VarSamp;
            case VWAP -> AggregateStatisticsKernels.Vwap;
            case WEIGHTED_AVG -> AggregateStatisticsKernels.WeightedAvg;
            case WEIGHTED_STDDEV_FREQ -> AggregateStatisticsKernels.WeightedStdDevFreq;
            case WEIGHTED_STDDEV_REL -> AggregateStatisticsKernels.WeightedStdDevRel;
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
     * How the partial states of the family of {@code call}, an aggregate over the output of {@code input}, merge, or
     * null for a call that has no kernel yet, whose legacy function's flags decide. The digits of the values of its
     * argument decide some, see {@link #isExactWideSum}, which a null {@code input} reads from the argument's type.
     */
    static @Nullable MergeRule mergeRule(FunctionExpression call, @Nullable LogicalPlan input) {
        call = call.withoutAggregateFilters();
        final AggregateLowering.Family family = call.getOverload().getAggregateLowering();
        if (family == null) {
            return call.getOverload().getImplementation() instanceof AggregateKernelFactory ? MergeRule.NONE : null;
        }
        return switch (family) {
            // a list of LONG values appends the values of partial states, which reorders values its selection reorders
            // anyway, and the values of a DOUBLE sort as the group finishes
            case APPROX_COUNT_DISTINCT, BIT_AND, BIT_OR, BIT_XOR, BOOL_AND, BOOL_OR, COUNT, COUNT_STAR, GROUPING, MAX, MIN, PERCENTILE_CONT,
                 PERCENTILE_DISC -> MergeRule.EXACT;
            // a flat histogram of LONG values adds the counts of partial states; legacy keeps the other histograms, whose
            // DOUBLE ranges follow the order of the values, in a pool of its own
            case APPROX_MEDIAN, APPROX_PERCENTILE -> ColumnType.tagOf(argumentType(call, 0)) == ColumnType.LONG && histogramPrecision(call) <= 2
                    && (family == AggregateLowering.Family.APPROX_MEDIAN || !ColumnType.isArray(call.argumentAt(1).getDataType())) ? MergeRule.EXACT : MergeRule.NONE;
            // the values of a group sort by the tokens of their rows as it finishes, whatever the order of the merges
            case ARG_MAX, ARG_MIN, ARRAY_AGG, FIRST, FIRST_NOT_NULL, LAST, LAST_NOT_NULL, SPARKLINE, TWAP -> MergeRule.BY_TOKEN;
            // the Kahan sums of the positions of the arrays of a group follow the order of its rows, as legacy's do
            case ARRAY_ELEM_AVG, ARRAY_ELEM_MAX, ARRAY_ELEM_MIN, ARRAY_ELEM_SUM -> MergeRule.INPUT_ORDER;
            // the state of the average of a DECIMAL is exact where its sum's is, see the sum below, and the average of a
            // DECIMAL8 or DECIMAL16 sums in a LONG that wraps, which adds up alike in any order: the group divides the
            // state as it finishes
            case AVG, AVG_RESCALE -> switch (ColumnType.tagOf(argumentType(call, 0))) {
                case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64, ColumnType.DECIMAL128 -> MergeRule.EXACT;
                case ColumnType.DECIMAL256 -> isExactWideSum(call, input) ? MergeRule.EXACT : MergeRule.PER_GROUP_ORDER;
                default -> MergeRule.PER_GROUP_ORDER;
            };
            case CORR, COVAR_POP, COVAR_SAMP, GEOMEAN, KSUM, KURTOSIS_POP, KURTOSIS_SAMP, NSUM, REGR_INTERCEPT, REGR_R2, REGR_SLOPE,
                 SKEWNESS_POP, SKEWNESS_SAMP, STDDEV_POP, STDDEV_SAMP, VAR_POP, VAR_SAMP, VWAP, WEIGHTED_AVG, WEIGHTED_STDDEV_FREQ,
                 WEIGHTED_STDDEV_REL -> MergeRule.PER_GROUP_ORDER;
            // the sets of text values live in no state that legacy merges, which plans them on one driver
            case COUNT_DISTINCT -> isText(argumentType(call, 0)) ? MergeRule.NONE : MergeRule.EXACT;
            case HAVERSINE_DIST_DEG -> MergeRule.NONE;
            // ties break by the slot order of a map that the values build in input order; BOOLEAN adds signs
            case MODE -> ColumnType.tagOf(argumentType(call, 0)) == ColumnType.BOOLEAN ? MergeRule.EXACT : MergeRule.INPUT_ORDER;
            // the order of the values of a group decides the result, which legacy keeps where no merge reaches it
            case IS_ORDERED, STRING_AGG, STRING_DISTINCT_AGG -> MergeRule.NONE;
            case SUM -> switch (ColumnType.tagOf(argumentType(call, 0))) {
                // a value of a DECIMAL of 32 to 128 bits takes at most 128 bits and a group has fewer than 2^63 rows, so
                // the sum takes at most 191 bits: it switches from its narrow slot to one at least 64 bits wider, where it
                // neither wraps nor fails, and adds up to the same exact sum in any order of the rows and the merges
                case ColumnType.DECIMAL32, ColumnType.DECIMAL64, ColumnType.DECIMAL128 -> MergeRule.EXACT;
                case ColumnType.DECIMAL256 -> isExactWideSum(call, input) ? MergeRule.EXACT : MergeRule.PER_GROUP_ORDER;
                // a DOUBLE or FLOAT sum rounds at each addition, and a DECIMAL8 or DECIMAL16 sum that lands on NULL
                // restarts at the next value, at a row that depends on the rows' order
                case ColumnType.DOUBLE, ColumnType.FLOAT, ColumnType.DECIMAL8, ColumnType.DECIMAL16 -> MergeRule.PER_GROUP_ORDER;
                default -> MergeRule.EXACT;
            };
        };
    }

    /**
     * Whether the result of {@code call}, an aggregate over the output of {@code input}, can fail as its group finishes,
     * which makes the result the error of its cell, see {@link AggregateKernel#finish(long, long, int, ColumnBuffer)}:
     * an average of a DECIMAL whose sum, rescaled to the scale of the result, can pass the digits of a Decimal256, a sum
     * of a DECIMAL256 that is not exact, see {@link #isExactWideSum}, a percentile, whose fraction can be out of range,
     * a sparkline, and a call that has no kernel of its family yet, whose legacy function computes the result. Every
     * other kernel finishes a group without failing: it counts, compares or copies the values, adds them up where they
     * neither wrap nor fail, or computes a DOUBLE.
     */
    static boolean canFinishFail(FunctionExpression call, @Nullable LogicalPlan input) {
        call = call.withoutAggregateFilters();
        final AggregateLowering.Family family = call.getOverload().getAggregateLowering();
        if (family == null) {
            return true;
        }
        return switch (family) {
            case AVG, AVG_RESCALE -> ColumnType.isDecimal(argumentType(call, 0)) && !isExactAverage(call, input);
            case SUM -> ColumnType.tagOf(argumentType(call, 0)) == ColumnType.DECIMAL256 && !isExactWideSum(call, input);
            case APPROX_MEDIAN, APPROX_PERCENTILE, PERCENTILE_CONT, PERCENTILE_DISC, SPARKLINE -> true;
            case APPROX_COUNT_DISTINCT, ARG_MAX, ARG_MIN, ARRAY_AGG, ARRAY_ELEM_AVG, ARRAY_ELEM_MAX, ARRAY_ELEM_MIN, ARRAY_ELEM_SUM,
                 BIT_AND, BIT_OR, BIT_XOR, BOOL_AND, BOOL_OR, CORR, COUNT, COUNT_DISTINCT, COUNT_STAR, COVAR_POP, COVAR_SAMP, FIRST,
                 FIRST_NOT_NULL, GEOMEAN, GROUPING, HAVERSINE_DIST_DEG, IS_ORDERED, KSUM, KURTOSIS_POP, KURTOSIS_SAMP, LAST,
                 LAST_NOT_NULL, MAX, MIN, MODE, NSUM, REGR_INTERCEPT, REGR_R2, REGR_SLOPE, SKEWNESS_POP, SKEWNESS_SAMP, STDDEV_POP,
                 STDDEV_SAMP, STRING_AGG, STRING_DISTINCT_AGG, TWAP, VAR_POP, VAR_SAMP, VWAP, WEIGHTED_AVG, WEIGHTED_STDDEV_FREQ,
                 WEIGHTED_STDDEV_REL -> false;
        };
    }

    /**
     * Whether {@code call}, an average of a DECIMAL over the output of {@code input}, divides its sum without failing:
     * the sum of a group of fewer than 2^63 values, of at most the digits of its argument's values, see
     * {@link DecimalDigits#of}, plus the digits the division at the scale of the result adds, and one of rounding,
     * fits {@link Decimals#MAX_PRECISION} digits, as does the scale of the result, see {@link DecimalLimbs#average256}.
     */
    private static boolean isExactAverage(FunctionExpression call, @Nullable LogicalPlan input) {
        final int digits = DecimalDigits.of(input, call.argumentAt(0));
        final int argumentScale = ColumnType.getDecimalScale(argumentType(call, 0));
        final int resultScale = ColumnType.getDecimalScale(call.getDataType());
        return digits >= 0 && resultScale < Decimals.MAX_SCALE
                && digits + GROUP_COUNT_DIGITS + Math.max(0, resultScale - argumentScale) + 1 <= Decimals.MAX_PRECISION;
    }

    /**
     * Whether the sum that {@code call}, a sum or an average of a DECIMAL256 over the output of {@code input}, keeps
     * never passes the 256 bits where it fails at a row that depends on the rows' order: its argument's values have at
     * most {@link #EXACT_WIDE_SUM_DIGITS} digits, see {@link DecimalDigits#of}, and a group has fewer than 2^63 rows.
     */
    private static boolean isExactWideSum(FunctionExpression call, @Nullable LogicalPlan input) {
        final int digits = DecimalDigits.of(input, call.argumentAt(0));
        return digits >= 0 && digits <= EXACT_WIDE_SUM_DIGITS;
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
            default -> declared;
        };
    }

    private static AssertionError bindsCall(AggregateLowering.Family family, int argumentType) {
        return new AssertionError(family + " over " + ColumnType.nameOf(argumentType) + " binds its call, see kernel(family, argumentType, resultType, position)");
    }

    /**
     * The bits of the constant argument {@code index} of {@code call} in the type its overload declares, see
     * {@link FixedBits#read}, which a function over {@code input} reads once: a bind variable reads the value of the
     * execution.
     */
    private static long constant(FunctionExpression call, int index, OutputSchema schema, RecordMetadata input, FunctionInstantiator instantiator,
                                 SqlExecutionContext context) throws SqlException {
        final Function constant = BatchExpression.recordFunction(call.argumentAt(index), schema, input, instantiator, context, null);
        try {
            constant.init(null, context);
            return FixedBits.read(constant, null, FunctionFactoryDescriptor.toTypeTag(call.getOverload().getArgTypeWithFlags(index)));
        } finally {
            Misc.free(constant);
        }
    }

    /**
     * The kernel of a GROUPING() or GROUPING_ID() call of {@code plan}, an aggregation with grouping sets: the bitmask of
     * the call's arguments that each set rolls up.
     */
    private static AggregateKernel grouping(AggregatePlan plan, FunctionExpression call) {
        final IntList keys = new IntList(call.getArgumentCount());
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            keys.add(LogicalPlans.groupingArgumentKeyIndex(plan, call.argumentAt(i)));
        }
        final ObjList<IntList> sets = plan.getGroupingSets();
        final IntList bitmasks = new IntList(sets.size());
        for (int i = 0, n = sets.size(); i < n; i++) {
            bitmasks.add(LogicalPlans.groupingBitmask(keys, sets.getQuick(i)));
        }
        return new AggregateStatisticsKernels.Grouping(bitmasks, LogicalPlans.groupingBitmask(keys, new IntList()));
    }

    /**
     * The precision of the histograms of an approx_percentile() or approx_median() call: its constant last argument,
     * which legacy's factory validated as the binder built the call's function, and the binder folded, or the default.
     */
    private static int histogramPrecision(FunctionExpression call) {
        final int index = call.getOverload().getAggregateLowering() == AggregateLowering.Family.APPROX_MEDIAN ? 1 : 2;
        return call.getArgumentCount() > index
                ? (int) ((ConstantExpression) call.argumentAt(index)).getLongValue()
                : ApproxPercentileLongGroupByDefaultFunctionFactory.DEFAULT_PRECISION;
    }

    private static boolean isText(int type) {
        return ColumnType.tagOf(type) == ColumnType.STRING || ColumnType.tagOf(type) == ColumnType.VARCHAR;
    }

    /**
     * The percentile argument 1 of {@code call}, a function over {@code input}, which the kernel of the call reads as each
     * execution opens.
     */
    private static AggregatePercentileKernels.Percentiles percentiles(FunctionExpression call, OutputSchema schema, RecordMetadata input,
                                                                      FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        return new AggregatePercentileKernels.Percentiles(BatchExpression.recordFunction(call.argumentAt(1), schema, input, instantiator, context, null),
                call.argumentAt(1).getPosition());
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

    /** Whether a batch may read this expression before it updates the corresponding group. */
    static boolean isComputedAhead(BoundExpression expression) {
        // A scalar callback can observe another aggregate or key on this row unless it explicitly allows read-ahead.
        return (expression.getFunctionFlags() & BoundExpression.RANDOM) == 0 && !SqlExecutionRequirements.requiresLiveWalProgress(expression)
                && expression.walk(node -> node instanceof FunctionExpression call
                        && call.getOverload().getImplementation() instanceof BatchKernelFactory<?> scalar && !scalar.canReadAhead()
                        ? TreeWalk.STOP : TreeWalk.CONTINUE);
    }

    /**
     * Whether the partial states of {@code call}, a call of an aggregation without keys whose every call has a kernel,
     * combine in the scan order of the morsels they aggregated to a result that no number of drivers changes, see
     * {@link BatchPartialAggregate}: the family merges exactly or by token, or it is a floating-point sum, average or
     * moment, whose merges reassociate its additions within the numeric rule of document 16 (decision D1), and its
     * state is fixed, as a state per morsel copies it. A DECIMAL sum or average fails at a row that depends on the
     * order of the additions, so it runs on one driver.
     */
    static boolean mergesByMorsel(FunctionExpression call) {
        call = call.withoutAggregateFilters();
        final AggregateLowering.Family family = call.getOverload().getAggregateLowering();
        if (family == null) {
            // An extension supplies its own kernel and has no stock fixed-state merge contract.
            return false;
        }
        final int type = argumentType(call, 0);
        return switch (family) {
            case AVG, SUM -> !ColumnType.isDecimal(type);
            case BIT_AND, BIT_OR, BIT_XOR, BOOL_AND, BOOL_OR, COUNT, COUNT_STAR, KSUM, KURTOSIS_POP, KURTOSIS_SAMP, NSUM, SKEWNESS_POP,
                 SKEWNESS_SAMP, STDDEV_POP, STDDEV_SAMP, VAR_POP, VAR_SAMP -> true;
            case ARG_MAX, ARG_MIN, FIRST, FIRST_NOT_NULL, LAST, LAST_NOT_NULL, MAX, MIN -> !isText(type) && !ColumnType.isArray(type)
                    && (call.getArgumentCount() < 2 || !isText(argumentType(call, 1)));
            case APPROX_COUNT_DISTINCT, APPROX_MEDIAN, APPROX_PERCENTILE, ARRAY_AGG, ARRAY_ELEM_AVG, ARRAY_ELEM_MAX, ARRAY_ELEM_MIN,
                 ARRAY_ELEM_SUM, AVG_RESCALE, CORR, COUNT_DISTINCT, COVAR_POP, COVAR_SAMP, GEOMEAN, GROUPING, HAVERSINE_DIST_DEG, IS_ORDERED,
                 MODE, PERCENTILE_CONT, PERCENTILE_DISC, REGR_INTERCEPT, REGR_R2, REGR_SLOPE, SPARKLINE, STRING_AGG, STRING_DISTINCT_AGG,
                 TWAP, VWAP, WEIGHTED_AVG, WEIGHTED_STDDEV_FREQ, WEIGHTED_STDDEV_REL -> false;
        };
    }

    /**
     * A volatile or observable argument, such as txid_current(), is evaluated at the grouped or joined row
     * that needs it, in call order. Other calls can read the same execution state, or fail before its next read.
     * A null grouping plan denotes a WINDOW JOIN. Its arguments read a joined row, while the input describes its slave.
     */
    static boolean readsArgumentsByRow(ObjList<FunctionExpression> calls, @Nullable GroupingPlan plan, LogicalPlan input) {
        for (int i = 0, n = calls.size(); i < n; i++) {
            final FunctionExpression call = calls.getQuick(i);
            FunctionFactoryDescriptor overload = call.getOverload();
            if (overload.getImplementation() instanceof FilteredAggregateFactory filter) {
                final BoundExpression predicate = call.argumentAt(call.getArgumentCount() - 1);
                if (predicate.getDataType() != ColumnType.BOOLEAN || call.isVolatile() || !isComputedAhead(call) || PlanRules.readsSubquery(call)) {
                    return true;
                }
                final boolean masksInput = AggregateFilters.canMask(call, plan);
                if (plan == null) {
                    // Only the slave input can establish the provenance of a window predicate's columns.
                    if (!masksInput || !LogicalPlans.readsOnly(call, input.getOutput()) || BatchFallibility.canFail(input, predicate)) {
                        return true;
                    }
                } else if (!masksInput && (BatchFallibility.canFail(input, predicate) || !AggregateFilters.canSelect(call, plan))) {
                    return true;
                }
                overload = filter.getBase();
            }
            final AggregateLowering.Family family = overload.getAggregateLowering();
            if (family == null && call.getArgumentCount() > 0 && !overload.isArgumentReadForEveryRow()) {
                // Only the extension's kernel knows which rows its current state still needs.
                return true;
            }
            final boolean needsPreviousValue = family == AggregateLowering.Family.IS_ORDERED
                    || family == AggregateLowering.Family.BOOL_AND || family == AggregateLowering.Family.BOOL_OR;
            if (!isComputedAhead(call) || call.isVolatile() && !(n == 1 && canBatchSingleVolatile(call, plan))) {
                return true;
            }
            if (needsPreviousValue) {
                // A group's previous values decide whether this row reads its argument. A fallible or observable
                // calculation must run on the demanded rows. A plain input column already carries its cell errors.
                final BoundExpression value = call.argumentAt(0);
                if (!(value instanceof ColumnExpression column && !column.isCast())
                        && (plan == null || BatchFallibility.canFail(plan.getChild(), value))) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Whether this ordinary aggregate can bind its boolean arguments to the input batch and read them in row and
     * call order after finding the groups. WAL waits and a lazy input need the resumable row reader, and SAMPLE BY
     * restarts its functions per bucket. Infallible, read-ahead-safe booleans use the dense loops.
     */
    private static boolean updatesBooleansInOrder(GroupingPlan plan) {
        if (!(plan instanceof AggregatePlan aggregate) || aggregate.getGroupingSets().size() > 1) {
            return false;
        }
        boolean ordered = false;
        for (int i = 0, n = plan.getAggregates().size(); i < n; i++) {
            final FunctionExpression call = plan.getAggregates().getQuick(i);
            final AggregateLowering.Family family = call.getOverload().getAggregateLowering();
            if (call.getArgumentCount() != 1 || family != AggregateLowering.Family.BOOL_AND && family != AggregateLowering.Family.BOOL_OR
                    || !isComputedAhead(call) || PlanRules.readsSubquery(call)) {
                return false;
            }
            final BoundExpression value = call.argumentAt(0);
            if (value.getDataType() != ColumnType.BOOLEAN) {
                // An untyped NULL is read through its BOOLEAN getter.
                return false;
            }
            ordered |= value.isVolatile() || !(value instanceof ColumnExpression column && !column.isCast())
                    && BatchFallibility.canFail(plan.getChild(), value);
        }
        return ordered;
    }

    /**
     * A sole volatile value can still be evaluated in bulk when no group update or decision input can fail and
     * no sibling can observe it. A token or ordering key first selects the rows whose values are needed.
     */
    private static boolean canBatchSingleVolatile(FunctionExpression call, @Nullable GroupingPlan plan) {
        if (!(plan instanceof AggregatePlan aggregate) || aggregate.getGroupingSets().size() > 1
                || call.getArgumentCount() == 0 || PlanRules.readsSubquery(call)) {
            return false;
        }
        final BoundExpression value = call.argumentAt(0);
        if (BatchFallibility.canFail(plan.getChild(), value)) {
            return false;
        }
        if (isPrimitiveReduction(call)) {
            return true;
        }
        final AggregateLowering.Family family = call.getOverload().getAggregateLowering();
        if ((family != AggregateLowering.Family.FIRST && family != AggregateLowering.Family.LAST
                && family != AggregateLowering.Family.ARG_MAX && family != AggregateLowering.Family.ARG_MIN) || !value.isVolatile()
                || ValueFamily.of(value.getDataType()) != ValueFamily.PRIMITIVE || ValueFamily.of(argumentType(call, 0)) != ValueFamily.PRIMITIVE) {
            return false;
        }
        for (int i = 1, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression key = call.argumentAt(i);
            final int type = key.getDataType();
            if (ValueFamily.of(type) != ValueFamily.PRIMITIVE || ValueFamily.of(argumentType(call, i)) != ValueFamily.PRIMITIVE
                    || ColumnType.tagOf(type) != argumentType(call, i) && !BatchConversions.convertsWithoutFailure(type)
                    || key.isVolatile() || BatchFallibility.canFail(plan.getChild(), key)) {
                return false;
            }
        }
        final AggregateKernel kernel = kernel(family, argumentType(call, 0), argumentType(call, 1));
        return kernel.hasDemandPass() && kernel.argumentType() == ColumnType.tagOf(value.getDataType());
    }

    /** How a kernel aggregate can evaluate its arguments once a batch's groups have been found. */
    static AggregateArguments.Order argumentOrder(GroupingPlan plan) {
        if (updatesBooleansInOrder(plan)) {
            return AggregateArguments.Order.DEMANDED_BOOLEAN;
        }
        return preparesReductionsInRowOrder(plan) ? AggregateArguments.Order.ROW : AggregateArguments.Order.COLUMN;
    }

    /** The inputs of these reductions can be written into dense buffers in SQL row and call order. */
    private static boolean preparesReductionsInRowOrder(GroupingPlan plan) {
        if (!(plan instanceof AggregatePlan aggregate) || aggregate.getGroupingSets().size() > 1) {
            return false;
        }
        boolean ordered = false;
        final ObjList<FunctionExpression> calls = plan.getAggregates();
        for (int i = 0, n = calls.size(); i < n; i++) {
            final FunctionExpression call = calls.getQuick(i);
            if (call.getArgumentCount() == 0 && call.getOverload().getAggregateLowering() == AggregateLowering.Family.COUNT_STAR) {
                continue;
            }
            if (!isPrimitiveReduction(call) || !isComputedAhead(call) || PlanRules.readsSubquery(call)) {
                return false;
            }
            if (call.isVolatile() && (n > 1 || BatchFallibility.canFail(plan.getChild(), call.argumentAt(0)))) {
                ordered = true;
            }
        }
        return ordered;
    }

    /** These reductions read every primitive input in full and their updates cannot fail. */
    private static boolean isPrimitiveReduction(FunctionExpression call) {
        if (call.getArgumentCount() != 1 || ValueFamily.of(call.argumentAt(0).getDataType()) != ValueFamily.PRIMITIVE) {
            return false;
        }
        final int type = argumentType(call, 0);
        if (ValueFamily.of(type) != ValueFamily.PRIMITIVE) {
            return false;
        }
        final AggregateLowering.Family family = call.getOverload().getAggregateLowering();
        return switch (family) {
            case COUNT, SUM, AVG, MIN, MAX -> kernel(family, type).argumentType() == ColumnType.tagOf(call.argumentAt(0).getDataType());
            case null, default -> false;
        };
    }

    private static AssertionError unreachable(AggregateLowering.Family family, int argumentType) {
        return new AssertionError("no signature of " + family + " accepts " + ColumnType.nameOf(argumentType));
    }

    /**
     * How the partial states of a family merge: in any order ({@link #EXACT}), in any order by the tokens of the rows
     * the states keep, which the scan's row ids must give ({@link #BY_TOKEN}), only in the input order of each group's
     * rows, which the merge of partial states does not keep ({@link #PER_GROUP_ORDER}), not at all, as the result
     * depends on the order of all the rows ({@link #INPUT_ORDER}), or not at all, as legacy keeps the state where no
     * merge reaches it ({@link #NONE}): the last two run on one driver.
     */
    enum MergeRule {
        BY_TOKEN,
        EXACT,
        INPUT_ORDER,
        NONE,
        PER_GROUP_ORDER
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

    /**
     * geomean() of a constant: the constant when it is positive and a row reached the group, NULL otherwise, as legacy's
     * GeomeanConstantGroupByFunction finishes it; the state is geomean()'s.
     */
    private static final class GeomeanConstant implements AggregateKernel {
        private static final AggregateKernel STATE = AggregateKernels.GeomeanDouble;
        private final double value;

        private GeomeanConstant(double constant) {
            this.value = constant > 0 ? constant : Double.NaN;
        }

        @Override
        public void addRows(long state, long rows) {
            STATE.addRows(state, rows);
        }

        @Override
        public int argumentType() {
            return STATE.argumentType();
        }

        @Override
        public void empty(long state) {
            STATE.empty(state);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long rows = Unsafe.getLong(Unsafe.getLong(states + ((long) i << 3)) + offset + Double.BYTES);
                Unsafe.putDouble(output + ((long) i << 3), rows == 0 ? Double.NaN : value);
            }
        }

        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            STATE.first(states, offset, values, rows, count);
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            STATE.merge(destinations, sources, offset, count);
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            STATE.next(states, offset, values, count);
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            STATE.reduce(state, values, lo, hi);
        }

        @Override
        public int resultType() {
            return STATE.resultType();
        }

        @Override
        public int stateSize() {
            return STATE.stateSize();
        }
    }
}
