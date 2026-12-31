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

package io.questdb.griffin.engine.functions.groupby;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntHashSet;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.Transient;
import org.jetbrains.annotations.TestOnly;

/**
 * Exact aggregate implementations that the fused parallel hash join GROUP BY accepts. Each class
 * merges partial results, keeps its whole state in fixed-size map value columns, keeps no per-group
 * state outside the map (no allocator, sets, sinks or histograms), and returns a result that does not
 * depend on the order of rows, because joined pairs have no order.
 * <p>
 * Each entry names a factory and the class it builds, and a unary class the type tag of the argument it was reviewed
 * and tested for. Lookups match exact classes, so a subclass or an aggregate added later keeps the ordinary plan until
 * it is reviewed and registered here. The registry lives in this package because most of the classes it names are
 * package-private.
 * <p>
 * The binder decides from the factory and the types of the arguments of a call without building the aggregate, see
 * {@link #isFusible(FunctionFactory, ObjList)}, and records {@link BoundExpression#HASH_JOIN_FUSIBLE}. Plan paranoia
 * checks the flag against every aggregate built for a call, see {@link #isFusible(Function)}.
 * {@link #isSupportedAggregate(Function)} checks the parallelism and stability of a built aggregate and its arguments
 * before it asks the registry.
 */
public final class HashJoinGroupByAggregates {
    // Every entry reads both arguments through getDouble(), so the argument functions convert
    // other types identically in both plans, and the entries carry no argument type.
    private static final ObjHashSet<Class<?>> BINARY = new ObjHashSet<>();
    private static final ObjList<Class<?>> CLASSES = new ObjList<>();
    // Factories whose every call builds a registered class: the binary and nullary entries.
    private static final ObjHashSet<Class<?>> EVERY_CALL_FACTORIES = new ObjHashSet<>();
    private static final int NO_TYPE = -2;
    private static final ObjHashSet<Class<?>> NULLARY = new ObjHashSet<>();
    // Maps a class to the argument type tag it was reviewed and tested for. A class may serve
    // other argument types as well: avg(boolean) returns AvgDoubleGroupByFunction, and the
    // function parser passes a narrower numeric argument through without a cast. Those
    // combinations keep the ordinary plan.
    private static final ObjIntHashMap<Class<?>> UNARY = new ObjIntHashMap<>(256, 0.5, NO_TYPE);
    // Maps a factory of unary entries to the type tags of the first arguments of the calls it builds a registered
    // class for.
    private static final ObjObjHashMap<Class<?>, IntHashSet> UNARY_FACTORIES = new ObjObjHashMap<>();
    // Factories that build another class over a constant argument.
    private static final ObjHashSet<Class<?>> VARIABLE_ARGUMENT_FACTORIES = new ObjHashSet<>();

    private HashJoinGroupByAggregates() {
    }

    @TestOnly
    public static ObjList<Class<?>> getSupportedClasses() {
        return new ObjList<>(CLASSES);
    }

    /**
     * Whether the registry names the class of the aggregate for the arity and argument type it has.
     */
    public static boolean isFusible(Function function) {
        final Class<?> type = function.getClass();
        if (function instanceof UnaryFunction unary) {
            return isSupportedUnary(type, unary.getArg().getType());
        }
        if (function instanceof BinaryFunction) {
            return isSupportedBinary(type);
        }
        return isSupportedNullary(type);
    }

    /**
     * Whether the registry names the class the factory builds for a call over the arguments, decided from the types of
     * the arguments and whether the first is constant, without building the aggregate.
     */
    public static boolean isFusible(FunctionFactory factory, @Transient ObjList<BoundExpression> args) {
        final Class<?> type = factory.getClass();
        if (EVERY_CALL_FACTORIES.contains(type)) {
            return true;
        }
        final IntHashSet argTags = UNARY_FACTORIES.get(type);
        if (argTags == null) {
            return false;
        }
        final BoundExpression arg = args.getQuick(0);
        return argTags.contains(ColumnType.tagOf(arg.getDataType()))
                && !(arg.isConstant() && VARIABLE_ARGUMENT_FACTORIES.contains(type));
    }

    /**
     * Whether the fused operator computes the aggregate: the aggregate and its arguments evaluate in parallel within
     * one execution, and the registry names its class for the arity and argument type it has.
     */
    public static boolean isSupportedAggregate(Function function) {
        if (!isParallelSafe(function)) {
            return false;
        }
        if (function instanceof UnaryFunction unary && !isParallelSafe(unary.getArg())) {
            return false;
        }
        if (function instanceof BinaryFunction binary && !(isParallelSafe(binary.getLeft()) && isParallelSafe(binary.getRight()))) {
            return false;
        }
        return isFusible(function);
    }

    public static boolean isSupportedBinary(Class<?> type) {
        return BINARY.contains(type);
    }

    public static boolean isSupportedNullary(Class<?> type) {
        return NULLARY.contains(type);
    }

    public static boolean isSupportedUnary(Class<?> type, int argType) {
        final int tag = UNARY.get(type);
        return tag != NO_TYPE && tag == ColumnType.tagOf(argType);
    }

    private static void addClass(Class<?> type) {
        if (!CLASSES.contains(type)) {
            CLASSES.add(type);
        }
    }

    private static void binary(Class<? extends FunctionFactory> factory, Class<?> type) {
        assert UNARY_FACTORIES.get(factory) == null;
        EVERY_CALL_FACTORIES.add(factory);
        BINARY.add(type);
        addClass(type);
    }

    private static boolean isParallelSafe(Function function) {
        return function.supportsParallelism() && function.isStableWithinExecution();
    }

    private static void nullary(Class<? extends FunctionFactory> factory, Class<?> type) {
        assert UNARY_FACTORIES.get(factory) == null;
        EVERY_CALL_FACTORIES.add(factory);
        NULLARY.add(type);
        addClass(type);
    }

    private static void unary(Class<? extends FunctionFactory> factory, Class<?> type, int argTag) {
        assert !EVERY_CALL_FACTORIES.contains(factory);
        assert UNARY.get(type) == NO_TYPE || UNARY.get(type) == argTag;
        UNARY.put(type, argTag);
        IntHashSet argTags = UNARY_FACTORIES.get(factory);
        if (argTags == null) {
            argTags = new IntHashSet();
            UNARY_FACTORIES.put(factory, argTags);
        }
        argTags.add(argTag);
        addClass(type);
    }

    private static void unaryOverVariable(Class<? extends FunctionFactory> factory, Class<?> type, int argTag) {
        unary(factory, type, argTag);
        VARIABLE_ARGUMENT_FACTORIES.add(factory);
    }

    static {
        nullary(CountGroupByFunctionFactory.class, CountLongConstGroupByFunction.class);

        unary(AvgDoubleGroupByFunctionFactory.class, AvgDoubleGroupByFunction.class, ColumnType.DOUBLE);
        unary(AvgIntGroupByFunctionFactory.class, AvgIntGroupByFunction.class, ColumnType.INT);
        unary(AvgLongGroupByFunctionFactory.class, AvgLongGroupByFunction.class, ColumnType.LONG);
        unary(AvgShortGroupByFunctionFactory.class, AvgShortGroupByFunction.class, ColumnType.SHORT);
        unary(AvgDecimalGroupByFunctionFactory.class, AvgDecimal8GroupByFunction.class, ColumnType.DECIMAL8);
        unary(AvgDecimalGroupByFunctionFactory.class, AvgDecimal16GroupByFunction.class, ColumnType.DECIMAL16);
        unary(AvgDecimalGroupByFunctionFactory.class, AvgDecimal32GroupByFunction.class, ColumnType.DECIMAL32);
        unary(AvgDecimalGroupByFunctionFactory.class, AvgDecimal64GroupByFunction.class, ColumnType.DECIMAL64);
        unary(AvgDecimalGroupByFunctionFactory.class, AvgDecimal128GroupByFunction.class, ColumnType.DECIMAL128);
        unary(AvgDecimalGroupByFunctionFactory.class, AvgDecimal256GroupByFunction.class, ColumnType.DECIMAL256);
        unary(AvgDecimalRescaleGroupByFunctionFactory.class, AvgDecimal8Rescale256GroupByFunction.class, ColumnType.DECIMAL8);
        unary(AvgDecimalRescaleGroupByFunctionFactory.class, AvgDecimal16Rescale256GroupByFunction.class, ColumnType.DECIMAL16);
        unary(AvgDecimalRescaleGroupByFunctionFactory.class, AvgDecimal32Rescale256GroupByFunction.class, ColumnType.DECIMAL32);
        unary(AvgDecimalRescaleGroupByFunctionFactory.class, AvgDecimal64Rescale256GroupByFunction.class, ColumnType.DECIMAL64);
        unary(AvgDecimalRescaleGroupByFunctionFactory.class, AvgDecimal128Rescale256GroupByFunction.class, ColumnType.DECIMAL128);
        unary(AvgDecimalRescaleGroupByFunctionFactory.class, AvgDecimal256Rescale256GroupByFunction.class, ColumnType.DECIMAL256);

        unary(SumDoubleGroupByFunctionFactory.class, SumDoubleGroupByFunction.class, ColumnType.DOUBLE);
        unary(SumFloatGroupByFunctionFactory.class, SumFloatGroupByFunction.class, ColumnType.FLOAT);
        unary(SumIntGroupByFunctionFactory.class, SumIntGroupByFunction.class, ColumnType.INT);
        unary(SumLongGroupByFunctionFactory.class, SumLongGroupByFunction.class, ColumnType.LONG);
        unary(SumShortGroupByFunctionFactory.class, SumShortGroupByFunction.class, ColumnType.SHORT);
        unary(SumLong256GroupByFunctionFactory.class, SumLong256GroupByFunction.class, ColumnType.LONG256);
        unary(SumDecimalGroupByFunctionFactory.class, SumDecimal8GroupByFunction.class, ColumnType.DECIMAL8);
        unary(SumDecimalGroupByFunctionFactory.class, SumDecimal16GroupByFunction.class, ColumnType.DECIMAL16);
        unary(SumDecimalGroupByFunctionFactory.class, SumDecimal32GroupByFunction.class, ColumnType.DECIMAL32);
        unary(SumDecimalGroupByFunctionFactory.class, SumDecimal64GroupByFunction.class, ColumnType.DECIMAL64);
        unary(SumDecimalGroupByFunctionFactory.class, SumDecimal128GroupByFunction.class, ColumnType.DECIMAL128);
        unary(SumDecimalGroupByFunctionFactory.class, SumDecimal256GroupByFunction.class, ColumnType.DECIMAL256);
        unary(KSumDoubleGroupByFunctionFactory.class, KSumDoubleGroupByFunction.class, ColumnType.DOUBLE);
        unary(NSumDoubleGroupByFunctionFactory.class, NSumDoubleGroupByFunction.class, ColumnType.DOUBLE);
        unaryOverVariable(GeomeanDoubleGroupByFunctionFactory.class, GeomeanDoubleGroupByFunction.class, ColumnType.DOUBLE);

        // MinShort and MaxShort store and return INT. No min, max, sum or avg class exists for BYTE.
        unary(MinCharGroupByFunctionFactory.class, MinCharGroupByFunction.class, ColumnType.CHAR);
        unary(MinDateGroupByFunctionFactory.class, MinDateGroupByFunction.class, ColumnType.DATE);
        unary(MinDoubleGroupByFunctionFactory.class, MinDoubleGroupByFunction.class, ColumnType.DOUBLE);
        unary(MinFloatGroupByFunctionFactory.class, MinFloatGroupByFunction.class, ColumnType.FLOAT);
        unary(MinIntGroupByFunctionFactory.class, MinIntGroupByFunction.class, ColumnType.INT);
        unary(MinIPv4GroupByFunctionFactory.class, MinIPv4GroupByFunction.class, ColumnType.IPv4);
        unary(MinLongGroupByFunctionFactory.class, MinLongGroupByFunction.class, ColumnType.LONG);
        unary(MinShortGroupByFunctionFactory.class, MinShortGroupByFunction.class, ColumnType.SHORT);
        unary(MinTimestampGroupByFunctionFactory.class, MinTimestampGroupByFunction.class, ColumnType.TIMESTAMP);
        unary(MinDecimalGroupByFunctionFactory.class, MinDecimalGroupByFunctionFactory.Decimal8Func.class, ColumnType.DECIMAL8);
        unary(MinDecimalGroupByFunctionFactory.class, MinDecimalGroupByFunctionFactory.Decimal16Func.class, ColumnType.DECIMAL16);
        unary(MinDecimalGroupByFunctionFactory.class, MinDecimalGroupByFunctionFactory.Decimal32Func.class, ColumnType.DECIMAL32);
        unary(MinDecimalGroupByFunctionFactory.class, MinDecimalGroupByFunctionFactory.Decimal64Func.class, ColumnType.DECIMAL64);
        unary(MinDecimalGroupByFunctionFactory.class, MinDecimalGroupByFunctionFactory.Decimal128Func.class, ColumnType.DECIMAL128);
        unary(MinDecimalGroupByFunctionFactory.class, MinDecimalGroupByFunctionFactory.Decimal256Func.class, ColumnType.DECIMAL256);
        unary(MaxCharGroupByFunctionFactory.class, MaxCharGroupByFunction.class, ColumnType.CHAR);
        unary(MaxDateGroupByFunctionFactory.class, MaxDateGroupByFunction.class, ColumnType.DATE);
        unary(MaxDoubleGroupByFunctionFactory.class, MaxDoubleGroupByFunction.class, ColumnType.DOUBLE);
        unary(MaxFloatGroupByFunctionFactory.class, MaxFloatGroupByFunction.class, ColumnType.FLOAT);
        unary(MaxIntGroupByFunctionFactory.class, MaxIntGroupByFunction.class, ColumnType.INT);
        unary(MaxIPv4GroupByFunctionFactory.class, MaxIPv4GroupByFunction.class, ColumnType.IPv4);
        unary(MaxLongGroupByFunctionFactory.class, MaxLongGroupByFunction.class, ColumnType.LONG);
        unary(MaxShortGroupByFunctionFactory.class, MaxShortGroupByFunction.class, ColumnType.SHORT);
        unary(MaxTimestampGroupByFunctionFactory.class, MaxTimestampGroupByFunction.class, ColumnType.TIMESTAMP);
        unary(MaxDecimalGroupByFunctionFactory.class, MaxDecimalGroupByFunctionFactory.Decimal8Func.class, ColumnType.DECIMAL8);
        unary(MaxDecimalGroupByFunctionFactory.class, MaxDecimalGroupByFunctionFactory.Decimal16Func.class, ColumnType.DECIMAL16);
        unary(MaxDecimalGroupByFunctionFactory.class, MaxDecimalGroupByFunctionFactory.Decimal32Func.class, ColumnType.DECIMAL32);
        unary(MaxDecimalGroupByFunctionFactory.class, MaxDecimalGroupByFunctionFactory.Decimal64Func.class, ColumnType.DECIMAL64);
        unary(MaxDecimalGroupByFunctionFactory.class, MaxDecimalGroupByFunctionFactory.Decimal128Func.class, ColumnType.DECIMAL128);
        unary(MaxDecimalGroupByFunctionFactory.class, MaxDecimalGroupByFunctionFactory.Decimal256Func.class, ColumnType.DECIMAL256);

        unary(BitAndByteGroupByFunctionFactory.class, BitAndByteGroupByFunction.class, ColumnType.BYTE);
        unary(BitAndShortGroupByFunctionFactory.class, BitAndShortGroupByFunction.class, ColumnType.SHORT);
        unary(BitAndIntGroupByFunctionFactory.class, BitAndIntGroupByFunction.class, ColumnType.INT);
        unary(BitAndLongGroupByFunctionFactory.class, BitAndLongGroupByFunction.class, ColumnType.LONG);
        unary(BitOrByteGroupByFunctionFactory.class, BitOrByteGroupByFunction.class, ColumnType.BYTE);
        unary(BitOrShortGroupByFunctionFactory.class, BitOrShortGroupByFunction.class, ColumnType.SHORT);
        unary(BitOrIntGroupByFunctionFactory.class, BitOrIntGroupByFunction.class, ColumnType.INT);
        unary(BitOrLongGroupByFunctionFactory.class, BitOrLongGroupByFunction.class, ColumnType.LONG);
        unary(BitXorByteGroupByFunctionFactory.class, BitXorByteGroupByFunction.class, ColumnType.BYTE);
        unary(BitXorShortGroupByFunctionFactory.class, BitXorShortGroupByFunction.class, ColumnType.SHORT);
        unary(BitXorIntGroupByFunctionFactory.class, BitXorIntGroupByFunction.class, ColumnType.INT);
        unary(BitXorLongGroupByFunctionFactory.class, BitXorLongGroupByFunction.class, ColumnType.LONG);
        unary(BoolAndGroupByFunctionFactory.class, BoolAndGroupByFunction.class, ColumnType.BOOLEAN);
        unary(BoolOrGroupByFunctionFactory.class, BoolOrGroupByFunction.class, ColumnType.BOOLEAN);

        // The concrete subclasses of AbstractCountGroupByFunction, each with one LONG of state.
        unary(CountDoubleGroupByFunctionFactory.class, CountDoubleGroupByFunction.class, ColumnType.DOUBLE);
        unary(CountFloatGroupByFunctionFactory.class, CountFloatGroupByFunction.class, ColumnType.FLOAT);
        unary(CountIntGroupByFunctionFactory.class, CountIntGroupByFunction.class, ColumnType.INT);
        unary(CountLongGroupByFunctionFactory.class, CountLongGroupByFunction.class, ColumnType.LONG);
        unary(CountIPv4GroupByFunctionFactory.class, CountIPv4GroupByFunction.class, ColumnType.IPv4);
        unary(CountLong256GroupByFunctionFactory.class, CountLong256GroupByFunction.class, ColumnType.LONG256);
        unary(CountUuidGroupByFunctionFactory.class, CountUuidGroupByFunction.class, ColumnType.UUID);
        unary(CountStrGroupByFunctionFactory.class, CountStrGroupByFunction.class, ColumnType.STRING);
        unary(CountVarcharGroupByFunctionFactory.class, CountVarcharGroupByFunction.class, ColumnType.VARCHAR);
        unary(CountSymbolGroupByFunctionFactory.class, CountSymbolGroupByFunction.class, ColumnType.SYMBOL);
        unary(CountGeoHashGroupByFunctionFactory.class, CountGeoHashGroupByFunctionByte.class, ColumnType.GEOBYTE);
        unary(CountGeoHashGroupByFunctionFactory.class, CountGeoHashGroupByFunctionShort.class, ColumnType.GEOSHORT);
        unary(CountGeoHashGroupByFunctionFactory.class, CountGeoHashGroupByFunctionInt.class, ColumnType.GEOINT);
        unary(CountGeoHashGroupByFunctionFactory.class, CountGeoHashGroupByFunctionLong.class, ColumnType.GEOLONG);
        unary(CountDecimalGroupByFunctionFactory.class, CountDecimalGroupByFunctionFactory.Decimal8Func.class, ColumnType.DECIMAL8);
        unary(CountDecimalGroupByFunctionFactory.class, CountDecimalGroupByFunctionFactory.Decimal16Func.class, ColumnType.DECIMAL16);
        unary(CountDecimalGroupByFunctionFactory.class, CountDecimalGroupByFunctionFactory.Decimal32Func.class, ColumnType.DECIMAL32);
        unary(CountDecimalGroupByFunctionFactory.class, CountDecimalGroupByFunctionFactory.Decimal64Func.class, ColumnType.DECIMAL64);
        unary(CountDecimalGroupByFunctionFactory.class, CountDecimalGroupByFunctionFactory.Decimal128Func.class, ColumnType.DECIMAL128);
        unary(CountDecimalGroupByFunctionFactory.class, CountDecimalGroupByFunctionFactory.Decimal256Func.class, ColumnType.DECIMAL256);

        unary(StdDevSampleGroupByFunctionFactory.class, StdDevSampleGroupByFunctionFactory.StdDevSampleGroupByFunction.class, ColumnType.DOUBLE);
        unary(StdDevGroupByFunctionFactory.class, StdDevSampleGroupByFunctionFactory.StdDevSampleGroupByFunction.class, ColumnType.DOUBLE);
        unary(StdDevPopGroupByFunctionFactory.class, StdDevPopGroupByFunctionFactory.StdDevPopGroupByFunction.class, ColumnType.DOUBLE);
        unary(VarSampleGroupByFunctionFactory.class, VarSampleGroupByFunctionFactory.VarSampleGroupByFunction.class, ColumnType.DOUBLE);
        unary(VarGroupByFunctionFactory.class, VarSampleGroupByFunctionFactory.VarSampleGroupByFunction.class, ColumnType.DOUBLE);
        unary(VarPopGroupByFunctionFactory.class, VarPopGroupByFunctionFactory.VarPopGroupByFunction.class, ColumnType.DOUBLE);
        unary(SkewnessSampleGroupByFunctionFactory.class, SkewnessSampleGroupByFunctionFactory.SkewnessSampleGroupByFunction.class, ColumnType.DOUBLE);
        unary(SkewnessGroupByFunctionFactory.class, SkewnessSampleGroupByFunctionFactory.SkewnessSampleGroupByFunction.class, ColumnType.DOUBLE);
        unary(SkewnessPopGroupByFunctionFactory.class, SkewnessPopGroupByFunctionFactory.SkewnessPopGroupByFunction.class, ColumnType.DOUBLE);
        unary(KurtosisSampleGroupByFunctionFactory.class, KurtosisSampleGroupByFunctionFactory.KurtosisSampleGroupByFunction.class, ColumnType.DOUBLE);
        unary(KurtosisGroupByFunctionFactory.class, KurtosisSampleGroupByFunctionFactory.KurtosisSampleGroupByFunction.class, ColumnType.DOUBLE);
        unary(KurtosisPopGroupByFunctionFactory.class, KurtosisPopGroupByFunctionFactory.KurtosisPopGroupByFunction.class, ColumnType.DOUBLE);

        binary(CovarSampleGroupByFunctionFactory.class, CovarSampleGroupByFunctionFactory.CovarSampleGroupByFunction.class);
        binary(CovarPopGroupByFunctionFactory.class, CovarPopGroupByFunction.class);
        binary(CorrGroupByFunctionFactory.class, CorrGroupByFunctionFactory.CorrGroupByFunction.class);
        binary(RegressionSlopeFunctionFactory.class, RegressionSlopeFunctionFactory.RegressionSlopeFunction.class);
        binary(RegressionR2FunctionFactory.class, RegressionR2FunctionFactory.RegressionR2Function.class);
        binary(RegressionInterceptFunctionFactory.class, RegressionInterceptFunctionFactory.RegressionInterceptFunction.class);
        binary(WeightedStdDevReliabilityGroupByFunctionFactory.class, WeightedStdDevReliabilityGroupByFunctionFactory.WeightedStdDevReliabilityGroupByFunction.class);
        binary(WeightedStdDevGroupByFunctionFactory.class, WeightedStdDevReliabilityGroupByFunctionFactory.WeightedStdDevReliabilityGroupByFunction.class);
        binary(WeightedStdDevFrequencyGroupByFunctionFactory.class, WeightedStdDevFrequencyGroupByFunctionFactory.WeightedStdDevFrequencyGroupByFunction.class);
        binary(WeightedAvgDoubleGroupByFunctionFactory.class, WeightedAvgDoubleGroupByFunction.class);
        binary(VwapDoubleGroupByFunctionFactory.class, VwapDoubleGroupByFunction.class);
    }
}
