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
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryCacheBuilder;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TemporalReading;
import io.questdb.griffin.engine.functions.PolicyTextFunctionFactory;
import io.questdb.griffin.engine.functions.TemporalTextFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.ModeBooleanGroupByFunctionFactory;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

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
                    Assert.assertTrue(variant.isRelocatableScalar());
                }
            }
        }
        Assert.assertEquals("[date_text(Sm), date_text(Øm), date_text_ceil(Sm), date_text_ceil(Øm), date_text_exact(Sm), "
                + "date_text_exact(Øm), date_text_floor(Sm), date_text_floor(Øm), date_text_symmetric(Sm), date_text_symmetric(Øm), "
                + "timestamp_text(Sn), timestamp_text(Øn), timestamp_text_ceil(Sn), timestamp_text_ceil(Øn), timestamp_text_exact(Sn), "
                + "timestamp_text_exact(Øn), timestamp_text_floor(Sn), timestamp_text_floor(Øn), timestamp_text_symmetric(Sn), "
                + "timestamp_text_symmetric(Øn)]", signatures.toString());
        for (int textType : new int[]{ColumnType.STRING, ColumnType.VARCHAR, ColumnType.SYMBOL}) {
            final FunctionFactoryDescriptor conversion = PolicyTextFunctionFactory.of(textType);
            Assert.assertEquals(textType, FunctionFactoryDescriptor.toTypeTag(conversion.getArgTypeWithFlags(0)));
            Assert.assertSame(conversion, conversion.getPolicyVariant());
            Assert.assertTrue(conversion.isRelocatableScalar());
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
}
