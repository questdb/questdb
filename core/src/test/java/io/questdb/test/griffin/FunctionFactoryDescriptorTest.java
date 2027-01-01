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

package io.questdb.test.griffin;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryCache;
import io.questdb.griffin.FunctionFactoryCacheBuilder;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TemporalReading;
import io.questdb.griffin.WindowLowering;
import io.questdb.griffin.engine.functions.ArgSwappingFunctionFactory;
import io.questdb.griffin.engine.functions.NegatingFunctionFactory;
import io.questdb.griffin.engine.functions.PolicyTextFunctionFactory;
import io.questdb.griffin.engine.functions.TemporalTextFunctionFactory;
import io.questdb.griffin.engine.functions.catalogue.GlobFilesFunctionFactory;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.eq.EqIntFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.CountGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.ModeBooleanGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.SumIntGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.str.LengthStrFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestCountWindowFunctionFactory;
import io.questdb.griffin.engine.functions.window.RowNumberFunctionFactory;
import io.questdb.griffin.plan.logical.ComparisonOperator;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;
import java.util.TreeMap;
import java.util.TreeSet;

public class FunctionFactoryDescriptorTest {

    private static final StringSink sink = new StringSink();

    @Test
    public void testAggregateOrderDependence() throws SqlException {
        final TreeSet<String> tableOrder = new TreeSet<>();
        final TreeSet<String> inputOrder = new TreeSet<>();
        final TreeSet<String> independent = new TreeSet<>();
        for (FunctionFactory factory : new FunctionFactoryCacheBuilder().scan(null).build()) {
            final FunctionFactoryDescriptor descriptor = new FunctionFactoryDescriptor(factory);
            if (factory.isGroupBy()) {
                switch (descriptor.getOrderDependence()) {
                    case TABLE_ORDER -> tableOrder.add(descriptor.getName());
                    case INPUT_ORDER -> inputOrder.add(descriptor.getName());
                    case NONE -> independent.add(descriptor.getName());
                }
            } else {
                Assert.assertEquals(factory.getSignature(), FunctionFactory.OrderDependence.NONE, descriptor.getOrderDependence());
            }
        }
        Assert.assertEquals("[array_agg, first, first_not_null, last, last_not_null, sparkline, twap]", tableOrder.toString());
        Assert.assertEquals("[arg_max, arg_min, haversine_dist_deg, isOrdered, mode, string_agg, string_distinct_agg]", inputOrder.toString());
        Assert.assertEquals("[approx_count_distinct, approx_median, approx_percentile, array_elem_avg, array_elem_max, array_elem_min, "
                + "array_elem_sum, avg, bit_and, bit_or, bit_xor, bool_and, bool_or, corr, count, count_distinct, covar_pop, covar_samp, "
                + "geomean, grouping, grouping_id, ksum, kurtosis, kurtosis_pop, kurtosis_samp, max, min, mode, nsum, percentile_cont, percentile_disc, "
                + "quantile_cont, quantile_disc, regr_intercept, regr_r2, regr_slope, skewness, skewness_pop, skewness_samp, stddev, "
                + "stddev_pop, stddev_samp, sum, sum_t, sumx, var_pop, var_samp, variance, vwap, weighted_avg, weighted_stddev, "
                + "weighted_stddev_freq, weighted_stddev_rel]", independent.toString());
        Assert.assertEquals(FunctionFactory.OrderDependence.NONE, new FunctionFactoryDescriptor(new ModeBooleanGroupByFunctionFactory()).getOrderDependence());
    }

    @Test
    public void testArgumentReadForEveryRowBelongsToTheDeclaringClass() throws SqlException {
        final TreeSet<String> undeclared = new TreeSet<>();
        for (FunctionFactory factory : new FunctionFactoryCacheBuilder().scan(null).build()) {
            if (factory.isGroupBy() && !new FunctionFactoryDescriptor(factory).isArgumentReadForEveryRow()) {
                undeclared.add(factory.getSignature());
            }
        }
        // GroupByTest#testAggregatesDeclareHowTheyReadTheirArguments checks the declarations against the reads: every
        // aggregate reads its computed arguments in every update whatever the state of its group, except these, which
        // read them only for some rows, such as first() and bool_and(), or read no argument
        Assert.assertEquals("[arg_max(AD), arg_max(AL), arg_max(AN), arg_max(DD), arg_max(DL), arg_max(DN), arg_max(LD), arg_max(LN), "
                + "arg_max(ND), arg_max(NL), arg_max(NZ), arg_max(ZN), arg_max(ØD), arg_max(ØI), arg_max(ØL), arg_max(ØN), "
                + "arg_min(AD), arg_min(AL), arg_min(AN), arg_min(DD), arg_min(DL), arg_min(DN), arg_min(LD), arg_min(LN), "
                + "arg_min(ND), arg_min(NL), arg_min(NZ), arg_min(ZN), arg_min(ØD), arg_min(ØI), arg_min(ØL), arg_min(ØN), "
                + "bool_and(T), bool_or(T), count(), first(A), first(B), first(D), first(D[]), first(E), first(F), first(G), first(H), "
                + "first(I), first(K), first(L), first(M), first(N), first(S), first(T), first(X), first(Z), first(Ø), first(Ξ), "
                + "grouping(V), grouping_id(V), isOrdered(L), isOrdered(X), last(A), last(B), last(D), last(D[]), last(E), last(F), "
                + "last(G), last(H), last(I), last(K), last(L), last(M), last(N), last(S), last(T), last(X), last(Z), last(Ø), "
                + "last(Ξ)]", undeclared.toString());
        // a subclass may change how the aggregate reads its argument, so it does not inherit what its parent declares
        Assert.assertFalse(new FunctionFactoryDescriptor(new SumIntGroupByFunctionFactory() {
        }).isArgumentReadForEveryRow());
    }

    @Test
    public void testEmptyInputResultBelongsToTheDeclaringClass() throws SqlException {
        // a subclass may change what the aggregate computes, so it does not inherit what its parent declares
        Assert.assertEquals(FunctionFactory.EmptyInputResult.NULL, new FunctionFactoryDescriptor(new SumIntGroupByFunctionFactory()).getEmptyInputResult());
        Assert.assertEquals(FunctionFactory.EmptyInputResult.ZERO, new FunctionFactoryDescriptor(new CountGroupByFunctionFactory()).getEmptyInputResult());
        Assert.assertEquals(FunctionFactory.EmptyInputResult.UNKNOWN, new FunctionFactoryDescriptor(new SumIntGroupByFunctionFactory() {
        }).getEmptyInputResult());
        Assert.assertEquals(FunctionFactory.EmptyInputResult.UNKNOWN, new FunctionFactoryDescriptor(new LengthStrFunctionFactory()).getEmptyInputResult());
    }

    @Test
    public void testIntrinsicNamesHaveOnlyIntrinsicOverloads() throws SqlException {
        // A rule that reads FunctionExpression.getIntrinsicName() or FunctionFactoryCache.hasOnlyIntrinsicOverloads()
        // skips a call whose implementation carries no intrinsic annotation, so a built-in overload added without
        // one would silently drop the rule for its arguments. Among the scalars and among the aggregates, a name
        // is intrinsic in every built-in overload or in none; window and table functions, such as glob(s), which
        // lists files, are separate functions.
        final TreeMap<String, TreeSet<String>> intrinsic = new TreeMap<>();
        final TreeMap<String, TreeSet<String>> opaque = new TreeMap<>();
        for (FunctionFactory factory : new FunctionFactoryCacheBuilder().scan(null).build()) {
            if (factory.isWindow() || factory.isCursor() || factory instanceof GlobFilesFunctionFactory
                    || factory.getClass().getName().contains(".functions.test.")) {
                continue;
            }
            final FunctionFactoryDescriptor descriptor = new FunctionFactoryDescriptor(factory);
            final String key = (factory.isGroupBy() ? "aggregate " : "scalar ") + descriptor.getName();
            (descriptor.isIntrinsic() ? intrinsic : opaque).computeIfAbsent(key, k -> new TreeSet<>()).add(factory.getSignature());
        }
        final StringSink mixed = new StringSink();
        for (var entry : intrinsic.entrySet()) {
            final TreeSet<String> signatures = opaque.get(entry.getKey());
            if (signatures != null) {
                mixed.put(entry.getKey()).put(": ").put(signatures.toString()).put('\n');
            }
        }
        TestUtils.assertEquals("", mixed);
        // the names the rules match; FunctionFactoryCache derives !=, <>, <= and >= from these and keeps their
        // implementations, and with them the annotations
        for (String name : new String[]{
                "=", "<", ">", "in", "between", "within", "not", "and", "or", "like", "ilike",
                "~", "!~", "+", "-", "*", "/", "%", "cast", "dateadd", "hour"
        }) {
            Assert.assertTrue(name, intrinsic.containsKey("scalar " + name));
        }
        for (String name : new String[]{
                "count", "sum", "avg", "min", "max", "first", "last", "ksum", "nsum", "grouping", "grouping_id"
        }) {
            Assert.assertTrue(name, intrinsic.containsKey("aggregate " + name));
        }
    }

    @Test
    public void testNestedAliasesPreserveTheBoundImplementation() throws SqlException {
        final var base = new EqIntFunctionFactory();
        final var swapped = new ArgSwappingFunctionFactory("=", base);
        final var negated = new NegatingFunctionFactory("!=", swapped);
        final var alias = new FunctionFactoryDescriptor(negated);
        Assert.assertSame(negated, alias.getFactory());
        Assert.assertSame(base, alias.getImplementation());
        Assert.assertTrue(alias.isSwapped());
        Assert.assertTrue(alias.isNegated());
        Assert.assertEquals(ScalarLowering.Operation.EQ_INT, alias.getScalarLowering());
        Assert.assertEquals(new FunctionFactoryDescriptor(base).isIntrinsic(), alias.isIntrinsic());
        final var original = new FunctionFactoryDescriptor(new NegatingFunctionFactory("=", new ArgSwappingFunctionFactory("!=", negated)));
        Assert.assertSame(base, original.getImplementation());
        Assert.assertFalse(original.isSwapped());
        Assert.assertFalse(original.isNegated());
        Assert.assertTrue(original.isEquality());
        final ObjList<Function> args = new ObjList<>(2);
        args.add(IntConstant.ZERO);
        args.add(IntConstant.ZERO);
        final IntList positions = new IntList(2);
        positions.add(0);
        positions.add(1);
        try (Function equal = original.getFactory().newInstance(0, args, positions, null, null)) {
            Assert.assertTrue(equal.getBool(null));
        }
        final var custom = new NegatingFunctionFactory("!=", base) {
        };
        final var customAlias = new FunctionFactoryDescriptor(new ArgSwappingFunctionFactory("!=", custom));
        Assert.assertSame(custom, customAlias.getImplementation());
        Assert.assertNull(customAlias.getScalarLowering());
        Assert.assertFalse(customAlias.isIntrinsic());
        Assert.assertFalse(customAlias.isNegated());
        Assert.assertTrue(customAlias.isSwapped());
    }

    @Test
    public void testScalarLoweringBelongsToTheConcreteFactory() throws SqlException {
        final var builtin = new LengthStrFunctionFactory();
        Assert.assertEquals(ScalarLowering.Operation.LENGTH_STR, new FunctionFactoryDescriptor(builtin).getScalarLowering());
        Assert.assertNull(descriptorOf(builtin.getSignature()).getScalarLowering());
        Assert.assertNull(new FunctionFactoryDescriptor(new LengthStrFunctionFactory() {
        }).getScalarLowering());

        final var sumBuiltin = new SumIntGroupByFunctionFactory();
        final var sumDescriptor = new FunctionFactoryDescriptor(sumBuiltin);
        Assert.assertEquals(AggregateLowering.Family.SUM, sumDescriptor.getAggregateLowering());
        Assert.assertTrue(sumDescriptor.isIntrinsic());
        final var sumSubDescriptor = new FunctionFactoryDescriptor(new SumIntGroupByFunctionFactory() {
        });
        Assert.assertNull(sumSubDescriptor.getAggregateLowering());
        Assert.assertFalse(sumSubDescriptor.isIntrinsic());

        final var sumCustomDescriptor = new FunctionFactoryDescriptor(new SumIntGroupByFunctionFactory() {
            @Override
            public AggregateLowering.Family getAggregateLowering() {
                return AggregateLowering.Family.SUM;
            }

            @Override
            public boolean isAggregateIntrinsic() {
                return true;
            }
        });
        Assert.assertEquals(AggregateLowering.Family.SUM, sumCustomDescriptor.getAggregateLowering());
        Assert.assertTrue(sumCustomDescriptor.isIntrinsic());

        final var winBuiltin = new RowNumberFunctionFactory();
        Assert.assertEquals(WindowLowering.Family.ROW_NUMBER, new FunctionFactoryDescriptor(winBuiltin).getWindowLowering());
        Assert.assertNull(new FunctionFactoryDescriptor(new RowNumberFunctionFactory() {
        }).getWindowLowering());
        final var winCustomDescriptor = new FunctionFactoryDescriptor(new RowNumberFunctionFactory() {
            @Override
            public WindowLowering.Family getWindowLowering() {
                return WindowLowering.Family.ROW_NUMBER;
            }
        });
        Assert.assertEquals(WindowLowering.Family.ROW_NUMBER, winCustomDescriptor.getWindowLowering());
    }

    @Test
    public void testArrayTraitDeclarations() throws SqlException {
        final TreeSet<String> elementWise = new TreeSet<>();
        for (FunctionFactory factory : new FunctionFactoryCacheBuilder().scan(null).build()) {
            final FunctionFactoryDescriptor descriptor = new FunctionFactoryDescriptor(factory);
            Assert.assertEquals(factory.isArrayElementWiseScalar(), descriptor.isArrayElementWiseScalar());
            if (factory.isArrayElementWiseScalar()) {
                Assert.assertFalse(factory.getSignature(), factory.isGroupBy());
                elementWise.add(factory.getSignature());
            }
        }
        Assert.assertEquals("[array_elem_avg(D[]V), array_elem_max(D[]V), array_elem_min(D[]V), array_elem_sum(D[]V)]", elementWise.toString());
    }

    @Test
    public void testControlSymbolsAndQuotesAreInvalidFunctionNames() throws Exception {
        // The rejected names and characters must not depend on which classes initialized first: a new JVM validates
        // them before any SQL parser class initialized, and this one validates them again.
        final StringBuilder expected = new StringBuilder();
        for (String name : FunctionNameValidationMain.INVALID_NAMES) {
            expected.append("0: invalid function name character: ").append(name).append("(I)\n");
        }
        for (char c : FunctionNameValidationMain.INVALID_CHARS) {
            expected.append("0: invalid character: ").append(c).append('\n');
        }
        TestUtils.assertEquals(expected, TestUtils.runMainInNewJvm(FunctionNameValidationMain.class));
        TestUtils.assertEquals(expected, FunctionNameValidationMain.validateInvalidNames());
    }

    @Test
    public void testComparisonCastAndMembershipOverloads() {
        final FunctionFactoryCache cache = new FunctionFactoryCache(
                new DefaultTestCairoConfiguration("."),
                new FunctionFactoryCacheBuilder().scan(null).build()
        );
        final TreeSet<String> comparisons = new TreeSet<>();
        final ObjList<CharSequence> names = cache.getFactories().keys();
        for (int i = 0, n = names.size(); i < n; i++) {
            final ObjList<FunctionFactoryDescriptor> overloads = cache.getFactories().get(names.getQuick(i));
            for (int k = 0, m = overloads.size(); k < m; k++) {
                final FunctionFactoryDescriptor overload = overloads.getQuick(k);
                final ComparisonOperator operator = overload.getComparisonOperator();
                if (operator != null) {
                    Assert.assertEquals(overload.getFactory().getSignature(), 2, overload.getSigArgCount());
                    comparisons.add(operator + " " + overload.getName());
                }
                Assert.assertEquals(operator == ComparisonOperator.EQUAL, overload.isEquality());
                Assert.assertEquals(overload.getFactory().getSignature(), "cast".equals(overload.getName()), overload.isCast());
                Assert.assertEquals(overload.getFactory().getSignature(), "in".equals(overload.getName()), overload.getFactory().isMembershipTest());
            }
        }
        Assert.assertEquals(
                "[EQUAL =, GREATER >, GREATER_OR_EQUAL >=, LESS <, LESS_OR_EQUAL <=, NOT_EQUAL !=, NOT_EQUAL <>]",
                comparisons.toString()
        );
    }

    @Test
    public void testDeclarativeContractsAcrossRegistry() throws SqlException {
        final IntList argTypes = new IntList();
        for (FunctionFactory factory : new FunctionFactoryCacheBuilder().scan(null).build()) {
            final FunctionFactoryDescriptor descriptor = new FunctionFactoryDescriptor(factory);
            if (factory.isCursor()) {
                Assert.assertFalse(factory.getSignature(), factory.isGroupBy());
                Assert.assertFalse(factory.getSignature(), factory.isWindow());
                continue;
            }
            argTypes.clear();
            for (int i = 0, n = descriptor.getSigArgCount(); i < n; i++) {
                final int argWithFlags = descriptor.getArgTypeWithFlags(i);
                final int tag = FunctionFactoryDescriptor.toTypeTag(argWithFlags);
                if (tag == ColumnType.VAR_ARG) {
                    continue;
                }
                final int type;
                if (FunctionFactoryDescriptor.isArray(argWithFlags)) {
                    type = tag == ColumnType.DOUBLE || tag == ColumnType.LONG
                            ? ColumnType.encodeArrayType((short) tag, 1)
                            : ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
                } else {
                    type = switch (tag) {
                        case ColumnType.ARRAY -> ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
                        case ColumnType.DECIMAL -> ColumnType.getDecimalType(10, 2);
                        case ColumnType.GEOHASH -> ColumnType.getGeoHashTypeWithBits(20);
                        case ColumnType.TIMESTAMP -> ColumnType.TIMESTAMP_MICRO;
                        default -> tag;
                    };
                }
                argTypes.add(type);
            }
            final int resultType = factory.getResultType(argTypes);
            if (ColumnType.isCursor(resultType)) {
                Assert.assertFalse(factory.getSignature(), factory.isGroupBy());
                Assert.assertFalse(factory.getSignature(), factory.isWindow());
            }
            if (factory.isRandom()) {
                Assert.assertTrue(
                        "random factory must also be non-deterministic: " + factory.getSignature(),
                        factory.isNonDeterministic()
                );
            }
        }
    }

    @Test
    public void testFrameAggregateDeclarations() throws SqlException {
        final ObjList<FunctionFactory> factories = new ObjList<>();
        final TreeSet<String> groupByNames = new TreeSet<>();
        for (FunctionFactory factory : new FunctionFactoryCacheBuilder().scan(null).build()) {
            factories.add(factory);
            if (factory.isGroupBy()) {
                groupByNames.add(new FunctionFactoryDescriptor(factory).getName());
            }
        }
        final TreeSet<String> frameAggregates = new TreeSet<>();
        final TreeSet<String> orderReadingNamesakes = new TreeSet<>();
        for (int i = 0, n = factories.size(); i < n; i++) {
            final FunctionFactory factory = factories.getQuick(i);
            final String name = new FunctionFactoryDescriptor(factory).getName();
            if (!factory.isWindow()) {
                Assert.assertFalse(factory.getSignature(), factory.isFrameAggregate());
            } else if (factory.isFrameAggregate()) {
                Assert.assertTrue(factory.getSignature(), groupByNames.contains(name) || factory instanceof TestCountWindowFunctionFactory);
                frameAggregates.add(name);
            } else if (groupByNames.contains(name)) {
                orderReadingNamesakes.add(factory.getSignature());
            }
        }
        Assert.assertEquals("[avg, corr, count, covar_pop, covar_samp, ksum, max, min, percentile_cont, percentile_disc, quantile_cont, "
                + "quantile_disc, stddev, stddev_pop, stddev_samp, sum, test_count, var_pop, var_samp, variance]", frameAggregates.toString());
        // EMA and VWEMA, which require ORDER BY
        Assert.assertEquals("[avg(DSD), avg(DSDD)]", orderReadingNamesakes.toString());
    }

    @Test
    public void testGroupingSetIndicatorDeclarations() throws SqlException {
        final TreeSet<String> indicators = new TreeSet<>();
        for (FunctionFactory factory : new FunctionFactoryCacheBuilder().scan(null).build()) {
            if (factory.isGroupingSetIndicator()) {
                Assert.assertTrue(factory.getSignature(), factory.isGroupBy());
                indicators.add(factory.getSignature());
            }
        }
        Assert.assertEquals("[grouping(V), grouping_id(V)]", indicators.toString());
    }

    @Test
    public void testLiveViewWindowTraitDeclarations() throws SqlException {
        final TreeSet<String> frameEndValues = new TreeSet<>();
        final TreeSet<String> lookingAhead = new TreeSet<>();
        final TreeSet<String> frameEndValueGaps = new TreeSet<>();
        final TreeSet<String> lookingAheadGaps = new TreeSet<>();
        final TreeSet<String> prefixCounts = new TreeSet<>();
        final TreeSet<String> prefixCountGaps = new TreeSet<>();
        for (FunctionFactory factory : new FunctionFactoryCacheBuilder().scan(null).build()) {
            final String name = new FunctionFactoryDescriptor(factory).getName();
            if (factory.isFrameEndValue()) {
                Assert.assertTrue(factory.getSignature(), factory.isWindow());
                frameEndValues.add(name);
            } else {
                frameEndValueGaps.add(name);
            }
            if (factory.isLookingAhead()) {
                Assert.assertTrue(factory.getSignature(), factory.isWindow());
                lookingAhead.add(name);
            } else {
                lookingAheadGaps.add(name);
            }
            if (factory.isPrefixCount()) {
                Assert.assertTrue(factory.getSignature(), factory.isWindow());
                prefixCounts.add(name);
            } else {
                prefixCountGaps.add(name);
            }
        }
        Assert.assertEquals("[last_value]", frameEndValues.toString());
        Assert.assertEquals("[lead]", lookingAhead.toString());
        Assert.assertEquals("[dense_rank, rank, row_number]", prefixCounts.toString());
        // every overload of a name declares the traits of the name, which the cache reads by name
        frameEndValues.retainAll(frameEndValueGaps);
        Assert.assertEquals("[]", frameEndValues.toString());
        lookingAhead.retainAll(lookingAheadGaps);
        Assert.assertEquals("[]", lookingAhead.toString());
        prefixCounts.retainAll(prefixCountGaps);
        Assert.assertEquals("[]", prefixCounts.toString());
        final FunctionFactoryCache cache = new FunctionFactoryCache(
                new DefaultTestCairoConfiguration("."),
                new FunctionFactoryCacheBuilder().scan(null).build()
        );
        Assert.assertTrue(cache.isFrameEndValue("Last_Value"));
        Assert.assertFalse(cache.isFrameEndValue("first_value"));
        Assert.assertFalse(cache.isFrameEndValue(null));
        Assert.assertTrue(cache.isLookingAhead("LEAD"));
        Assert.assertFalse(cache.isLookingAhead("lag"));
        Assert.assertFalse(cache.isLookingAhead(null));
        Assert.assertTrue(cache.isPrefixCount("Row_Number"));
        Assert.assertTrue(cache.isPrefixCount("DENSE_RANK"));
        Assert.assertFalse(cache.isPrefixCount("percent_rank"));
        Assert.assertFalse(cache.isPrefixCount(null));
    }

    @Test
    public void testLiveViewWindowTraitsOfMixedOverloads() {
        // A name takes the frame-end value, which admits frames, only where every overload declares it, and looks
        // ahead or counts the rows up to the current row, which reject them, where any overload does, an aggregate
        // that is a window function as well included.
        final FunctionFactoryCache cache = new FunctionFactoryCache(
                new DefaultTestCairoConfiguration("."),
                List.of(
                        windowFactory("every_end(D)", false, true, false, false),
                        windowFactory("every_end(L)", false, true, false, false),
                        windowFactory("mixed_end(D)", false, true, false, false),
                        windowFactory("mixed_end(L)", false, false, false, false),
                        windowFactory("mixed_ahead(D)", false, false, false, false),
                        windowFactory("mixed_ahead(L)", false, false, true, false),
                        windowFactory("mixed_count(D)", false, false, false, false),
                        windowFactory("mixed_count(L)", false, false, false, true),
                        windowFactory("grouped_end(D)", true, true, false, false),
                        windowFactory("grouped_ahead(D)", true, false, true, false),
                        windowFactory("grouped_count(D)", true, false, false, true)
                )
        );
        Assert.assertTrue(cache.isFrameEndValue("every_end"));
        Assert.assertFalse(cache.isFrameEndValue("mixed_end"));
        Assert.assertTrue(cache.isLookingAhead("mixed_ahead"));
        Assert.assertTrue(cache.isFrameEndValue("grouped_end"));
        Assert.assertFalse(cache.isLookingAhead("grouped_end"));
        Assert.assertTrue(cache.isLookingAhead("grouped_ahead"));
        Assert.assertFalse(cache.isFrameEndValue("grouped_ahead"));
        Assert.assertTrue(cache.isPrefixCount("mixed_count"));
        Assert.assertFalse(cache.isLookingAhead("mixed_count"));
        Assert.assertTrue(cache.isPrefixCount("grouped_count"));
        Assert.assertFalse(cache.isPrefixCount("every_end"));
        Assert.assertFalse(cache.isPrefixCount("mixed_ahead"));
    }

    @Test
    public void testNullPropagatingDeclarations() throws SqlException {
        final TreeSet<String> propagating = new TreeSet<>();
        final TreeSet<String> nonPropagatingArithmetic = new TreeSet<>();
        for (FunctionFactory factory : new FunctionFactoryCacheBuilder().scan(null).build()) {
            final String name = new FunctionFactoryDescriptor(factory).getName();
            if (factory.isNullPropagating()) {
                propagating.add(name);
            } else if (name.length() == 1 && "+-*/%".indexOf(name.charAt(0)) > -1) {
                nonPropagatingArithmetic.add(factory.getSignature());
            }
        }
        Assert.assertEquals(
                "[%, *, +, -, /, array_sort, base64, geo_distance_meters, hour, json_extract, lpad, md5, regexp_replace, rpad, sha1, sha256, to_char]",
                propagating.toString()
        );
        // an array combined with a NULL scalar yields an array of NULL elements, not a NULL array
        Assert.assertEquals("[*(D[]D), +(D[]D), -(DD[]), -(D[]D), /(DD[]), /(D[]D)]", nonPropagatingArithmetic.toString());
    }

    @Test
    public void testPatternMatchDeclarations() throws SqlException {
        final TreeMap<FunctionFactory.PatternMatch, TreeSet<String>> matches = new TreeMap<>();
        for (FunctionFactory factory : new FunctionFactoryCacheBuilder().scan(null).build()) {
            final FunctionFactoryDescriptor descriptor = new FunctionFactoryDescriptor(factory);
            final String name = descriptor.getName();
            final FunctionFactory.PatternMatch match = factory.getPatternMatch();
            if (match != FunctionFactory.PatternMatch.NONE) {
                matches.computeIfAbsent(match, k -> new TreeSet<>()).add(name);
            }
            final FunctionFactory.PatternMatch expected = switch (name) {
                case "like", "ilike" -> FunctionFactory.PatternMatch.LIKE;
                case "~" ->
                        descriptor.getSigArgCount() == 2 ? FunctionFactory.PatternMatch.REGEX : FunctionFactory.PatternMatch.NONE;
                case "!~" -> FunctionFactory.PatternMatch.NOT_REGEX;
                case "within" -> FunctionFactory.PatternMatch.GEOHASH_PREFIX;
                default -> FunctionFactory.PatternMatch.NONE;
            };
            Assert.assertEquals(factory.getSignature(), expected, match);
        }
        Assert.assertEquals("{LIKE=[ilike, like], REGEX=[~], NOT_REGEX=[!~], GEOHASH_PREFIX=[within]}", matches.toString());
    }

    @Test
    public void testPolicyVariants() throws SqlException {
        // Only the factories whose functions parse the text of an argument themselves have a policy variant; it
        // keeps the signature, and the variant of a variant is the variant itself.
        final TreeSet<String> variants = new TreeSet<>();
        for (FunctionFactory factory : new FunctionFactoryCacheBuilder().scan(null).build()) {
            final FunctionFactoryDescriptor descriptor = new FunctionFactoryDescriptor(factory);
            final FunctionFactoryDescriptor variant = descriptor.getPolicyVariant();
            if (variant != descriptor) {
                variants.add(factory.getClass().getSimpleName() + ' ' + factory.getSignature());
                Assert.assertNotSame(factory, variant.getFactory());
                Assert.assertSame(factory.getClass(), variant.getFactory().getClass());
                Assert.assertEquals(factory.getSignature(), variant.getFactory().getSignature());
                Assert.assertSame(variant, variant.getPolicyVariant());
                Assert.assertSame(variant.getFactory(), variant.getFactory().getPolicyVariant());
            }
        }
        Assert.assertEquals("[CastStrToDecimalFunctionFactory cast(Sξ), CastVarcharToDecimalFunctionFactory cast(Øξ), "
                + "EqSymTimestampFunctionFactory =(KN), InTimestampTimestampFunctionFactory in(NV)]", variants.toString());
        // of the conversions the binder records, those of runtime-constant temporal text have a variant, and the
        // conversion a policy records for other text is a variant of its own
        final TreeSet<String> signatures = new TreeSet<>();
        for (int textType : new int[]{ColumnType.STRING, ColumnType.VARCHAR}) {
            for (int type : new int[]{ColumnType.DATE, ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
                for (int i = -1; i < TemporalReading.values().length; i++) {
                    final FunctionFactoryDescriptor conversion = TemporalTextFunctionFactory.of(textType, type, i < 0 ? null : TemporalReading.values()[i]);
                    signatures.add(conversion.getFactory().getSignature());
                    Assert.assertEquals(textType, FunctionFactoryDescriptor.toTypeTag(conversion.getArgTypeWithFlags(0)));
                    Assert.assertEquals(ColumnType.tagOf(type), FunctionFactoryDescriptor.toTypeTag(conversion.getArgTypeWithFlags(1)));
                    final FunctionFactoryDescriptor variant = conversion.getPolicyVariant();
                    Assert.assertNotSame(conversion, variant);
                    Assert.assertEquals(conversion.getFactory().getSignature(), variant.getFactory().getSignature());
                    Assert.assertSame(variant, variant.getPolicyVariant());
                }
            }
        }
        Assert.assertEquals("[date_text(Sm), date_text(Øm), date_text_ceil(Sm), date_text_ceil(Øm), date_text_exact(Sm), "
                + "date_text_exact(Øm), date_text_floor(Sm), date_text_floor(Øm), date_text_symmetric(Sm), date_text_symmetric(Øm), "
                + "timestamp_text(Sn), timestamp_text(Øn), timestamp_text_ceil(Sn), timestamp_text_ceil(Øn), timestamp_text_exact(Sn), "
                + "timestamp_text_exact(Øn), timestamp_text_floor(Sn), timestamp_text_floor(Øn), timestamp_text_symmetric(Sn), "
                + "timestamp_text_symmetric(Øn)]", signatures.toString());
        // SYMBOL text converts only for a comparison, and both TIMESTAMP precisions share a conversion
        signatures.clear();
        for (TemporalReading reading : TemporalReading.values()) {
            for (int type : new int[]{ColumnType.DATE, ColumnType.TIMESTAMP_MICRO}) {
                final FunctionFactoryDescriptor conversion = TemporalTextFunctionFactory.of(ColumnType.SYMBOL, type, reading);
                signatures.add(conversion.getFactory().getSignature());
                Assert.assertEquals(ColumnType.SYMBOL, FunctionFactoryDescriptor.toTypeTag(conversion.getArgTypeWithFlags(0)));
                Assert.assertEquals(ColumnType.tagOf(type), FunctionFactoryDescriptor.toTypeTag(conversion.getArgTypeWithFlags(1)));
            }
            for (int textType : new int[]{ColumnType.STRING, ColumnType.VARCHAR, ColumnType.SYMBOL}) {
                Assert.assertSame(TemporalTextFunctionFactory.of(textType, ColumnType.TIMESTAMP_MICRO, reading),
                        TemporalTextFunctionFactory.of(textType, ColumnType.TIMESTAMP_NANO, reading));
            }
        }
        Assert.assertEquals("[date_text_ceil(Km), date_text_exact(Km), date_text_floor(Km), date_text_symmetric(Km), "
                + "timestamp_text_ceil(Kn), timestamp_text_exact(Kn), timestamp_text_floor(Kn), timestamp_text_symmetric(Kn)]", signatures.toString());
        for (int textType : new int[]{ColumnType.STRING, ColumnType.VARCHAR, ColumnType.SYMBOL}) {
            final FunctionFactoryDescriptor conversion = PolicyTextFunctionFactory.of(textType);
            Assert.assertEquals(textType, FunctionFactoryDescriptor.toTypeTag(conversion.getArgTypeWithFlags(0)));
            Assert.assertSame(conversion, conversion.getPolicyVariant());
        }
    }

    @Test
    public void testSignatureWithArrayAsAFirstArgument() throws SqlException {
        FunctionFactoryDescriptor descriptor = descriptorOf("=(S[]S)");

        Assert.assertEquals(2, descriptor.getSigArgCount());
        // S[]
        Assert.assertTrue(isArray(descriptor, 0));
        Assert.assertFalse(isConstant(descriptor, 0));
        assertType(descriptor, 0);
        // S
        Assert.assertFalse(isArray(descriptor, 1));
        Assert.assertFalse(isConstant(descriptor, 1));
        assertType(descriptor, 1);
    }

    @Test
    public void testSignatureWithArrayAsASecondArgument() throws SqlException {
        FunctionFactoryDescriptor descriptor = descriptorOf("=(SS[])");

        Assert.assertEquals(2, descriptor.getSigArgCount());
        // S
        Assert.assertFalse(isArray(descriptor, 0));
        Assert.assertFalse(isConstant(descriptor, 0));
        assertType(descriptor, 0);
        // S[]
        Assert.assertTrue(isArray(descriptor, 1));
        Assert.assertFalse(isConstant(descriptor, 1));
        assertType(descriptor, 1);
    }

    @Test
    public void testSignatureWithConstantArrayAsAFirstArgument() throws SqlException {
        FunctionFactoryDescriptor descriptor = descriptorOf("=(s[]S)");

        Assert.assertEquals(2, descriptor.getSigArgCount());
        // s[]
        Assert.assertTrue(isArray(descriptor, 0));
        Assert.assertTrue(isConstant(descriptor, 0));
        assertType(descriptor, 0);
        // S
        Assert.assertFalse(isArray(descriptor, 1));
        Assert.assertFalse(isConstant(descriptor, 1));
        assertType(descriptor, 1);
    }

    @Test
    public void testSignatureWithConstantArrayAsASecondArgument() throws SqlException {
        FunctionFactoryDescriptor descriptor = descriptorOf("=(Ss[])");

        Assert.assertEquals(2, descriptor.getSigArgCount());
        // S
        Assert.assertFalse(isArray(descriptor, 0));
        Assert.assertFalse(isConstant(descriptor, 0));
        assertType(descriptor, 0);
        // s[]
        Assert.assertTrue(isArray(descriptor, 1));
        Assert.assertTrue(isConstant(descriptor, 1));
        assertType(descriptor, 1);
    }

    @Test
    public void testTranslateBrokenSignatureWithArray() {
        assertFailTranslateSignature("=", "=(Ss]aV)", "offending: ']'");
        assertFailTranslateSignature("abs", "abs(S[)", "offending array: '['");
        assertFailTranslateSignature(">", "=([])", "offending array: '['");
        assertFailTranslateSignature("not", "=(s])", "offending: ']'");
    }

    @Test
    public void testTranslateSignatureWithArray() {
        sink.clear();
        FunctionFactoryDescriptor.translateSignature("=", "=(Ss[]aV)", sink);
        Assert.assertEquals("=(string, const string[], const char, var_arg)", sink.toString());
    }

    private static void assertFailTranslateSignature(CharSequence funcName, String signature, String expectedErrorMsg) {
        try {
            sink.clear();
            FunctionFactoryDescriptor.translateSignature(funcName, signature, sink);
            Assert.fail();
        } catch (IllegalArgumentException err) {
            TestUtils.assertEquals(expectedErrorMsg, err.getMessage());
        }
    }

    private static void assertType(FunctionFactoryDescriptor descriptor, int argIndex) {
        Assert.assertEquals(ColumnType.STRING, FunctionFactoryDescriptor.toTypeTag(descriptor.getArgTypeWithFlags(argIndex)));
    }

    private static FunctionFactoryDescriptor descriptorOf(String signature) throws SqlException {
        return new FunctionFactoryDescriptor(new FunctionFactory() {
            @Override
            public String getSignature() {
                return signature;
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                throw new UnsupportedOperationException();
            }
        });
    }

    private static boolean isArray(FunctionFactoryDescriptor descriptor, int argIndex) {
        return FunctionFactoryDescriptor.isArray(descriptor.getArgTypeWithFlags(argIndex));
    }

    private static boolean isConstant(FunctionFactoryDescriptor descriptor, int argIndex) {
        return FunctionFactoryDescriptor.isConstant(descriptor.getArgTypeWithFlags(argIndex));
    }

    private static FunctionFactory windowFactory(
            String signature,
            boolean isGroupBy,
            boolean isFrameEndValue,
            boolean isLookingAhead,
            boolean isPrefixCount
    ) {
        return new FunctionFactory() {
            @Override
            public String getSignature() {
                return signature;
            }

            @Override
            public boolean isFrameEndValue() {
                return isFrameEndValue;
            }

            @Override
            public boolean isGroupBy() {
                return isGroupBy;
            }

            @Override
            public boolean isLookingAhead() {
                return isLookingAhead;
            }

            @Override
            public boolean isPrefixCount() {
                return isPrefixCount;
            }

            @Override
            public boolean isWindow() {
                return true;
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                throw new UnsupportedOperationException();
            }
        };
    }
}
