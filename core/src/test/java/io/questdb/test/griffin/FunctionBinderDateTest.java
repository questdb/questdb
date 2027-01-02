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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.TemporalReading;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.TemporalTextFunctionFactory;
import io.questdb.griffin.engine.functions.TimestampOffsetFunctionFactory;
import io.questdb.griffin.engine.functions.columns.TimestampColumn;
import io.questdb.griffin.engine.functions.constants.DateConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TableFunctionTestUtils;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.time.Instant;

import static io.questdb.test.griffin.FunctionBindingHarness.binary;
import static io.questdb.test.griffin.FunctionBindingHarness.call;
import static io.questdb.test.griffin.FunctionBindingHarness.cast;
import static io.questdb.test.griffin.FunctionBindingHarness.constant;
import static io.questdb.test.griffin.FunctionBindingHarness.literal;
import static io.questdb.test.griffin.FunctionBindingHarness.parameter;

public class FunctionBinderDateTest extends AbstractCairoTest {
    @Test
    public void testInDeclaresMembershipAndTemporalReadings() {
        // every IN holds when its key matches any element, and the IN over a TIMESTAMP or DATE key compares each element
        // with the key, reading it exactly, and searches the intervals of its text; a comparison is no membership test
        final ObjList<FunctionFactoryDescriptor> overloads = engine.getFunctionFactoryCache().getOverloadList("in");
        Assert.assertTrue(overloads.size() > 1);
        int temporalCount = 0;
        for (int i = 0, n = overloads.size(); i < n; i++) {
            final FunctionFactory factory = overloads.getQuick(i).getFactory();
            Assert.assertTrue(factory.getSignature(), factory.isMembershipTest());
            if (factory.isIntervalSearch()) {
                temporalCount++;
                Assert.assertEquals(-1, factory.getComparedTimestampIndex(0));
                for (int index = 1; index < 4; index++) {
                    Assert.assertEquals(0, factory.getComparedTimestampIndex(index));
                    Assert.assertEquals(TemporalReading.EXACT, factory.getTemporalReading(index));
                }
            } else {
                Assert.assertEquals(factory.getSignature(), -1, factory.getComparedTimestampIndex(1));
            }
        }
        Assert.assertEquals(1, temporalCount);
        Assert.assertFalse(comparisonFactory("=", ColumnType.TIMESTAMP, 2).isMembershipTest());
    }

    @Test
    public void testFormatterWorkersKeepSeparateBuffersAndFullPrecision() throws Exception {
        assertMemoryLeak(() -> {
            final FunctionParser parser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
            final OutputSchema original = new OutputSchema().add(1, "unused", ColumnType.INT, true)
                    .add(70, "nt", ColumnType.TIMESTAMP_NANO, true);
            final OutputSchema firstLayout = new OutputSchema().add(70, "nt", ColumnType.TIMESTAMP_NANO, true);
            final OutputSchema secondLayout = new OutputSchema().add(80, "unused", ColumnType.INT, true)
                    .add(70, "nt", ColumnType.TIMESTAMP_NANO, true);
            try (FunctionBindingHarness binder = new FunctionBindingHarness(engine, parser)) {
                final FunctionExpression expression = (FunctionExpression) binder.bind(
                        binary("to_str", literal("nt"), constant("'yyyy-MM-dd HH:mm:ss.SSSUUUNNN'")),
                        original, null, sqlExecutionContext);
                try (Function first = binder.instantiate(expression, firstLayout, sqlExecutionContext);
                     Function second = binder.instantiate(expression, secondLayout, sqlExecutionContext)) {
                    Assert.assertFalse(first.isThreadSafe());
                    Assert.assertFalse(second.isThreadSafe());
                    binder.clear();
                    parser.clear();
                    original.clear();
                    firstLayout.clear();
                    secondLayout.clear();
                    final CharSequence firstA = first.getStrA(timestampRecord(0, 123_456_789L));
                    final CharSequence firstB = first.getStrB(timestampRecord(0, 987_654_321L));
                    final CharSequence secondA = second.getStrA(timestampRecord(1, 1_000_000_001L));
                    TestUtils.assertEquals("1970-01-01 00:00:00.123456789", firstA);
                    TestUtils.assertEquals("1970-01-01 00:00:00.987654321", firstB);
                    TestUtils.assertEquals("1970-01-01 00:00:01.000000001", secondA);
                    Assert.assertNull(first.getStrA(timestampRecord(0, Numbers.LONG_NULL)));
                    Assert.assertEquals(-1, second.getStrLen(timestampRecord(1, Numbers.LONG_NULL)));
                }
            }
        });
    }

    @Test
    public void testDateParameterReadsTextAsItsComparisonDoes() throws Exception {
        // a DATE parameter no comparison reads receives constant text as a timestamp literal at millisecond precision,
        // as master reads it: no epoch, zone or ISO week form, a finer fraction truncated; text a comparison reads stays text,
        // which the binder or the conversion reads by the comparison's rule
        assertMemoryLeak(() -> {
            final FunctionResolver resolver = new FunctionResolver(configuration, engine.getFunctionFactoryCache());
            final FunctionResolver.Resolution resolution = new FunctionResolver.Resolution();
            final FunctionFactoryDescriptor toStr = overload("to_str", "to_str(Ms)");
            final String[][] texts = {
                    {"2024-01-02T00:00:00.0005Z", "2024-01-02T00:00:00Z"}, {"2024-01-02T10:11:12.123456789Z", "2024-01-02T10:11:12.123Z"},
                    {"2024", "2024-01-01T00:00:00Z"}, {"1969-12-31T23:59:59.9999Z", "1969-12-31T23:59:59.999Z"}
            };
            for (String[] text : texts) {
                final ObjList<Function> args = textArguments(text[0]);
                resolver.coerceArguments(resolution, toStr, 0, "to_str", args, positions(), FunctionResolver.TimestampTextError.INVALID_DATE, sqlExecutionContext);
                Assert.assertEquals(text[0], ColumnType.DATE, args.getQuick(0).getType());
                Assert.assertEquals(text[0], Instant.parse(text[1]).toEpochMilli(), args.getQuick(0).getDate(null));
                Misc.freeObjList(args);
            }
            for (String text : new String[]{"1704844800000", "2024-01-02 UTC", "2024-W01-2", "abc"}) {
                try {
                    resolver.coerceArguments(resolution, toStr, 0, "to_str", textArguments(text), positions(), FunctionResolver.TimestampTextError.INVALID_DATE, sqlExecutionContext);
                    Assert.fail(text);
                } catch (SqlException e) {
                    Assert.assertEquals(7, e.getPosition());
                    TestUtils.assertContains(e.getFlyweightMessage(), "Invalid date [str=" + text + "]");
                }
            }
            final FunctionFactoryDescriptor lt = overload("<", "<(MM)");
            final ObjList<Function> compared = textArguments("1704844800000");
            compared.setQuick(1, compared.getQuick(0));
            compared.setQuick(0, DateConstant.newInstance(0));
            resolver.coerceArguments(resolution, lt, 0, "<", compared, positions(), FunctionResolver.TimestampTextError.INVALID_DATE, sqlExecutionContext);
            Assert.assertEquals(ColumnType.STRING, compared.getQuick(1).getType());
            resolver.convertTemporalText(resolution, lt, compared, positions());
            Assert.assertSame(TemporalTextFunctionFactory.of(ColumnType.STRING, ColumnType.DATE, TemporalReading.CEIL), resolution.getConversion(1));
            Assert.assertEquals(1_704_844_800_000L, compared.getQuick(1).getDate(null));
            Misc.freeObjList(compared);
        });
    }

    @Test
    public void testComparedValueReadsAsTheComparisonReads() throws Exception {
        // the binder's one step reads constant text as the constant of the operand's type a comparison of each reading
        // reads, text an equality finds equal to no value as no value, and other text as its conversion
        assertMemoryLeak(() -> {
            final OutputSchema input = new OutputSchema().add(75, "s", ColumnType.STRING, true);
            try (FunctionBindingHarness binder = new FunctionBindingHarness(engine, new FunctionParser(configuration, engine.getFunctionFactoryCache()))) {
                final BoundExpression half = binder.bind(constant("'2024-01-02T00:00:00.0005Z'"), input, null, sqlExecutionContext);
                final long day = 1_704_153_600_000L;
                Assert.assertEquals(day + 1, ((ConstantExpression) binder.bindComparedValue(half, ColumnType.DATE, TemporalReading.CEIL)).getLongValue());
                Assert.assertEquals(day, ((ConstantExpression) binder.bindComparedValue(half, ColumnType.DATE, TemporalReading.FLOOR)).getLongValue());
                Assert.assertNull(binder.bindComparedValue(half, ColumnType.DATE, TemporalReading.EXACT));
                final ConstantExpression micros = (ConstantExpression) binder.bindComparedValue(half, ColumnType.TIMESTAMP_MICRO, TemporalReading.EXACT);
                Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, micros.getDataType());
                Assert.assertEquals(day * 1_000 + 500, micros.getLongValue());
                final BoundExpression none = binder.bindComparedValue(binder.bind(cast(constant("null"), "string"), input, null, sqlExecutionContext), ColumnType.DATE,
                        TemporalReading.EXACT);
                Assert.assertEquals(Numbers.LONG_NULL, ((ConstantExpression) none).getLongValue());
                final FunctionExpression column = (FunctionExpression) binder.bindComparedValue(binder.bind(literal("s", 4), input, null, sqlExecutionContext),
                        ColumnType.TIMESTAMP_NANO, TemporalReading.EXACT);
                Assert.assertTrue(column.isConversion());
                Assert.assertSame(TemporalTextFunctionFactory.of(ColumnType.STRING, ColumnType.TIMESTAMP_NANO, TemporalReading.EXACT), column.getOverload());
                final String[][] errors = {{"'abc'", "TIMESTAMP", "invalid timestamp"}, {"'abc'", "DATE", "Invalid date [str=abc]"},
                        {"'1677-01-01'", "TIMESTAMP_NS", "[TIMESTAMP -> TIMESTAMP_NS]"}};
                for (String[] error : errors) {
                    try {
                        binder.bindComparedValue(binder.bind(constant(error[0], 3), input, null, sqlExecutionContext), ColumnType.typeOf(error[1]),
                                TemporalReading.EXACT);
                        Assert.fail(error[0]);
                    } catch (SqlException e) {
                        Assert.assertEquals(3, e.getPosition());
                        TestUtils.assertContains(e.getFlyweightMessage(), error[2]);
                    }
                }
            }
        });
    }

    @Test
    public void testConversionHasCeilingUnlessItReadsTheCeiling() throws Exception {
        // a conversion reads text at the first value not before its instant for a CEIL reading, which is then also its
        // ceiling, and at the last one not after it for any other, which leaves it a ceiling of its own; constant,
        // runtime-constant and per-row text alike
        assertMemoryLeak(() -> {
            final String text = "2024-01-02T00:00:00.0000005Z";
            for (int type : new int[]{ColumnType.DATE, ColumnType.TIMESTAMP_MICRO}) {
                for (TemporalReading reading : TemporalReading.values()) {
                    final FunctionFactoryDescriptor conversion = TemporalTextFunctionFactory.of(ColumnType.STRING, type, reading);
                    for (int kind = 0; kind < 3; kind++) {
                        final boolean isRuntimeConstant = kind == 1;
                        final Function arg = kind == 0 ? new StrConstant(text) : new StrFunction() {
                            @Override
                            public CharSequence getStrA(Record rec) {
                                return text;
                            }

                            @Override
                            public CharSequence getStrB(Record rec) {
                                return text;
                            }

                            @Override
                            public boolean isRuntimeConstant() {
                                return isRuntimeConstant;
                            }
                        };
                        try (Function function = TemporalTextFunctionFactory.convert(conversion, arg, type, 0)) {
                            function.init(null, sqlExecutionContext);
                            final long value = type == ColumnType.DATE ? function.getDate(null) : function.getTimestamp(null);
                            final long ceil = type == ColumnType.DATE ? function.getDateCeil(value) : function.getTimestampCeil(value);
                            Assert.assertEquals(reading + " " + kind, reading != TemporalReading.CEIL, function.hasCeil());
                            Assert.assertEquals(reading + " " + kind, function.hasCeil(), ceil != value);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testConstantTextConvertsWhereItIsBuilt() throws Exception {
        // a conversion reads constant text where it is built, failing there, or reading text it rejects as NULL as a
        // policy variant
        assertMemoryLeak(() -> {
            final FunctionFactoryDescriptor ceil = TemporalTextFunctionFactory.of(ColumnType.STRING, ColumnType.TIMESTAMP_NANO, TemporalReading.CEIL);
            final FunctionFactoryDescriptor lenient = ceil.getPolicyVariant();
            final String[][] texts = {{"abc", "Invalid date [str=abc]"}, {"1677-01-01", "[TIMESTAMP -> TIMESTAMP_NS]"}};
            for (String[] text : texts) {
                try {
                    TemporalTextFunctionFactory.convert(ceil, new StrConstant(text[0]), ColumnType.TIMESTAMP_NANO, 9).close();
                    Assert.fail(text[0]);
                } catch (SqlException e) {
                    Assert.assertEquals(9, e.getPosition());
                    TestUtils.assertContains(e.getFlyweightMessage(), text[1]);
                }
                try (Function function = TemporalTextFunctionFactory.convert(lenient, new StrConstant(text[0]), ColumnType.TIMESTAMP_NANO, 9)) {
                    Assert.assertTrue(function.isConstant());
                    Assert.assertEquals(Numbers.LONG_NULL, function.getTimestamp(null));
                }
            }
            try (Function function = TemporalTextFunctionFactory.convert(ceil, new StrConstant("2024-01-02"),
                    ColumnType.TIMESTAMP_NANO, 9)) {
                Assert.assertTrue(function.isConstant());
                Assert.assertEquals(1_704_153_600_000_000_000L, function.getTimestamp(null));
            }
        });
    }

    @Test
    public void testPolicySubstitutionConvertsLeniently() throws Exception {
        // runtime-constant text a substitution places in a parameter of a call an EXPIRE ROWS policy states converts
        // through the policy variant, which reads text that spells no value as NULL text, where a query's conversion
        // fails
        assertMemoryLeak(() -> {
            final FunctionParser parser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
            final OutputSchema input = new OutputSchema().add(72, "ts", ColumnType.TIMESTAMP_MICRO, true).add(75, "s", ColumnType.STRING, true);
            bindVariableService.clear();
            bindVariableService.setStr("s", "abc");
            try (FunctionBindingHarness binder = new FunctionBindingHarness(engine, parser)) {
                final BoundExpressionRewriter rewriter = binder.getRewriter();
                final ObjList<ExpressionNode> arguments = new ObjList<>();
                arguments.add(constant("'h'"));
                arguments.add(constant("1"));
                arguments.add(literal("s", 3));
                for (boolean isPolicy : new boolean[]{false, true}) {
                    final FunctionExpression shift = (FunctionExpression) binder.bind(call("dateadd", arguments), input, null, sqlExecutionContext);
                    Assert.assertFalse(isConversion(shift.argumentAt(2)));
                    if (isPolicy) {
                        shift.markPolicyPredicate();
                    }
                    final FunctionExpression substituted = (FunctionExpression) rewriter.substituteColumnChecked(shift, 75,
                            binder.bind(parameter(":s", 7), input, null, sqlExecutionContext));
                    final FunctionExpression conversion = (FunctionExpression) substituted.argumentAt(2);
                    Assert.assertTrue(conversion.isConversion());
                    Assert.assertEquals(isPolicy, conversion.isPolicyPredicate());
                    final FunctionFactory factory = conversion.getOverload().getFactory();
                    Assert.assertEquals(isPolicy, factory.getPolicyVariant() == factory);
                    try (Function function = binder.instantiate(substituted, input, sqlExecutionContext)) {
                        if (isPolicy) {
                            function.init(null, sqlExecutionContext);
                            Assert.assertEquals(Numbers.LONG_NULL, function.getTimestamp(null));
                        } else {
                            try {
                                function.init(null, sqlExecutionContext);
                                function.getTimestamp(null);
                                Assert.fail();
                            } catch (ImplicitCastException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: `abc` [STRING -> TIMESTAMP_NS]");
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testInListIntervalElementsCarryTheSearchTheBinderParsed() throws Exception {
        assertMemoryLeak(() -> {
            final FunctionParser parser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
            final OutputSchema input = new OutputSchema().add(72, "ts", ColumnType.TIMESTAMP_MICRO, true)
                    .add(74, "d", ColumnType.DATE, true);
            try (FunctionBindingHarness binder = new FunctionBindingHarness(engine, parser)) {
                final ObjList<ExpressionNode> arguments = new ObjList<>();
                arguments.add(literal("ts"));
                arguments.add(constant("'2024-01-15T00:00:00.000000Z;1h'", 6));
                arguments.add(constant("'2024-03-01'", 17));
                arguments.add(cast(constant("'1704844800000000'", 31), "symbol"));
                final FunctionExpression in = (FunctionExpression) binder.bind(call("in", arguments), input, null, sqlExecutionContext);
                // the hour from 2024-01-15T00:00
                assertElementIntervals(in.argumentAt(1), ColumnType.TIMESTAMP_MICRO, 1_705_276_800_000_000L, 1_705_280_399_999_999L);
                // a timestamp is a point, which the list compares as a value
                Assert.assertNull(((ConstantExpression) in.argumentAt(2)).getIntervalSearch());
                // folded text over a TIMESTAMP key reads a number as epoch microseconds, as a comparison with a TIMESTAMP
                // reads it: a point, which the list compares as a value
                final ConstantExpression folded = (ConstantExpression) in.argumentAt(3);
                Assert.assertNull(folded.getIntervalSearch());
                Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, folded.getDataType());
                Assert.assertEquals(1_704_844_800_000_000L, folded.getLongValue());

                // so does a string literal, and the point it spells keeps no text, which a consumer would read at another
                // precision
                arguments.setQuick(3, constant("'1704844800000000'", 31));
                final FunctionExpression literal = (FunctionExpression) binder.bind(call("in", arguments), input, null, sqlExecutionContext);
                final ConstantExpression epochLiteral = (ConstantExpression) literal.argumentAt(3);
                Assert.assertNull(epochLiteral.getIntervalSearch());
                Assert.assertNull(epochLiteral.getTimestampText());
                Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, epochLiteral.getDataType());
                Assert.assertEquals(1_704_844_800_000_000L, epochLiteral.getLongValue());
                // a timestamp literal keeps its text
                Assert.assertEquals("2024-03-01", ((ConstantExpression) literal.argumentAt(2)).getTimestampText().toString());

                // text over a DATE key reads a number as epoch milliseconds, as a comparison with a DATE reads it: a point,
                // which the list compares as a value
                arguments.setQuick(0, literal("d"));
                arguments.setQuick(3, constant("'1707523200000'", 31));
                final FunctionExpression dates = (FunctionExpression) binder.bind(call("in", arguments), input, null, sqlExecutionContext);
                final ConstantExpression epoch = (ConstantExpression) dates.argumentAt(3);
                Assert.assertNull(epoch.getIntervalSearch());
                // 2024-02-10
                Assert.assertEquals(ColumnType.DATE, epoch.getDataType());
                Assert.assertEquals(1_707_523_200_000L, epoch.getLongValue());
                try (Function function = binder.instantiate(dates, input, sqlExecutionContext)) {
                    function.init(null, sqlExecutionContext);
                    Assert.assertTrue(function.getBool(dateRecord(1, 1_705_280_399_999L)));
                    Assert.assertFalse(function.getBool(dateRecord(1, 1_705_280_400_000L)));
                    Assert.assertTrue(function.getBool(dateRecord(1, 1_707_523_200_000L)));
                    Assert.assertFalse(function.getBool(dateRecord(1, 1_707_523_200_001L)));
                    Assert.assertTrue(function.getBool(dateRecord(1, 1_709_251_200_000L)));
                }
            }
        });
    }

    @Test
    public void testInListDropsMembersTheKeyCannotHoldInOrder() throws Exception {
        assertMemoryLeak(() -> {
            final FunctionParser parser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
            final OutputSchema input = new OutputSchema().add(72, "ts", ColumnType.TIMESTAMP_MICRO, true)
                    .add(75, "s", ColumnType.STRING, true);
            // 2024-01-01T00:00:00Z
            final long micros = 1_704_067_200_000_000L;
            final int count = 2000;
            try (FunctionBindingHarness binder = new FunctionBindingHarness(engine, parser)) {
                // each microsecond member is followed by a nanosecond member no microsecond key holds, which drops out
                final ObjList<ExpressionNode> arguments = new ObjList<>();
                arguments.add(literal("ts", 1));
                for (int k = 0; k < count; k++) {
                    arguments.add(constant(String.format("'2024-01-01T00:00:00.%06dZ'", k), 10 + 2 * k));
                    arguments.add(constant(String.format("'2024-01-01T00:00:00.%09dZ'", k * 1000 + 1), 11 + 2 * k));
                }
                final FunctionExpression in = (FunctionExpression) binder.bind(call("in", arguments), input, null, sqlExecutionContext);
                Assert.assertEquals(count + 1, in.getArgumentCount());
                Assert.assertEquals(count + 1, in.getArgumentPositions().size());
                Assert.assertEquals(1, in.getArgumentPosition(0));
                for (int k = 0; k < count; k++) {
                    final ConstantExpression member = (ConstantExpression) in.argumentAt(k + 1);
                    Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, member.getDataType());
                    Assert.assertEquals(micros + k, member.getLongValue());
                    Assert.assertEquals(10 + 2 * k, in.getArgumentPosition(k + 1));
                }

                // a member after those that drop out reports its error at its own position
                arguments.add(constant("true", 9_999));
                try {
                    binder.bind(call("in", arguments), input, null, sqlExecutionContext);
                    Assert.fail();
                } catch (SqlException e) {
                    Assert.assertEquals(9_999, e.getPosition());
                    TestUtils.assertContains(e.getFlyweightMessage(), "cannot compare TIMESTAMP with type BOOLEAN");
                }

                // the first member that drops out stays, at its own precision, when the rest would leave a single text
                // member, which the IN would read as intervals
                arguments.clear();
                arguments.add(literal("ts", 1));
                for (int k = 0; k < count; k++) {
                    arguments.add(constant(String.format("'2024-01-01T00:00:00.%09dZ'", k * 1000 + 1), 10 + k));
                    if (k == count / 2) {
                        arguments.add(literal("s", 5));
                    }
                }
                final FunctionExpression single = (FunctionExpression) binder.bind(call("in", arguments), input, null, sqlExecutionContext);
                Assert.assertEquals(3, single.getArgumentCount());
                Assert.assertEquals(3, single.getArgumentPositions().size());
                final ConstantExpression first = (ConstantExpression) single.argumentAt(1);
                Assert.assertEquals(ColumnType.TIMESTAMP_NANO, first.getDataType());
                Assert.assertEquals(micros * 1000 + 1, first.getLongValue());
                Assert.assertEquals(10, single.getArgumentPosition(1));
                Assert.assertTrue(single.argumentAt(2) instanceof ColumnExpression);
                Assert.assertEquals(5, single.getArgumentPosition(2));

                // and so it does when it is the only member to drop out
                final ObjList<ExpressionNode> pair = new ObjList<>();
                pair.add(literal("ts", 1));
                pair.add(constant("'2024-01-01T00:00:00.000000001Z'", 10));
                pair.add(literal("s", 5));
                final FunctionExpression kept = (FunctionExpression) binder.bind(call("in", pair), input, null, sqlExecutionContext);
                Assert.assertEquals(3, kept.getArgumentCount());
                Assert.assertEquals(3, kept.getArgumentPositions().size());
                Assert.assertEquals(ColumnType.TIMESTAMP_NANO, kept.argumentAt(1).getDataType());
                Assert.assertEquals(micros * 1000 + 1, ((ConstantExpression) kept.argumentAt(1)).getLongValue());
                Assert.assertEquals(10, kept.getArgumentPosition(1));
                Assert.assertTrue(kept.argumentAt(2) instanceof ColumnExpression);
                Assert.assertEquals(5, kept.getArgumentPosition(2));

                // they all drop out when the one member left, the last, is no text
                arguments.remove(count / 2 + 2);
                arguments.add(constant("'2024-01-01T00:00:00.000002Z'", 5));
                final FunctionExpression instant = (FunctionExpression) binder.bind(call("in", arguments), input, null, sqlExecutionContext);
                Assert.assertEquals(2, instant.getArgumentCount());
                Assert.assertEquals(2, instant.getArgumentPositions().size());
                Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, instant.argumentAt(1).getDataType());
                Assert.assertEquals(micros + 2, ((ConstantExpression) instant.argumentAt(1)).getLongValue());
                Assert.assertEquals(5, instant.getArgumentPosition(1));

                // a member that carries an administrative fact stays, at its own precision, wherever it is
                final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
                descriptors.add(new FunctionFactoryDescriptor(new FunctionFactory() {
                    @Override
                    public int getExecutionRequirements() {
                        return SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT;
                    }

                    @Override
                    public int getResultType(IntList argTypes) {
                        return ColumnType.TIMESTAMP_NANO;
                    }

                    @Override
                    public String getSignature() {
                        return "admin_nanos()";
                    }

                    @Override
                    public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                                CairoConfiguration configuration, SqlExecutionContext executionContext) {
                        return TimestampConstant.newInstance(micros * 1000 + 7, ColumnType.TIMESTAMP_NANO);
                    }
                }));
                engine.getFunctionFactoryCache().getFactories().put("admin_nanos", descriptors);
                try {
                    arguments.clear();
                    arguments.add(literal("ts", 1));
                    for (int k = 0; k < count; k++) {
                        arguments.add(constant(String.format("'2024-01-01T00:00:00.%06dZ'", k), 10 + 3 * k));
                        arguments.add(constant(String.format("'2024-01-01T00:00:00.%09dZ'", k * 1000 + 1), 11 + 3 * k));
                        if (k % 500 == 0) {
                            arguments.add(call("admin_nanos", new ObjList<>()));
                            arguments.getLast().position = 12 + 3 * k;
                        }
                    }
                    final FunctionExpression administrative = (FunctionExpression) binder.bind(call("in", arguments), input, null, sqlExecutionContext);
                    Assert.assertEquals(count + count / 500 + 1, administrative.getArgumentCount());
                    Assert.assertEquals(count + count / 500 + 1, administrative.getArgumentPositions().size());
                    int index = 1;
                    for (int k = 0; k < count; k++) {
                        final ConstantExpression member = (ConstantExpression) administrative.argumentAt(index);
                        Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, member.getDataType());
                        Assert.assertEquals(micros + k, member.getLongValue());
                        Assert.assertEquals(10 + 3 * k, administrative.getArgumentPosition(index++));
                        if (k % 500 == 0) {
                            final ConstantExpression fact = (ConstantExpression) administrative.argumentAt(index);
                            Assert.assertEquals(ColumnType.TIMESTAMP_NANO, fact.getDataType());
                            Assert.assertEquals(micros * 1000 + 7, fact.getLongValue());
                            Assert.assertNotNull(fact.getAdministrativeFact());
                            Assert.assertEquals(12 + 3 * k, administrative.getArgumentPosition(index++));
                        }
                    }
                } finally {
                    TableFunctionTestUtils.unregister(engine, "admin_nanos");
                }
            }
        });
    }

    @Test
    public void testNativeResolutionTruncationAdoptsArgumentAndRebuildsWithoutAst() throws Exception {
        assertMemoryLeak(() -> {
            final int[] constructions = {0};
            final ObjList<Function> constructed = new ObjList<>();
            final FunctionParser parser = new FunctionParser(configuration, new FunctionResolver(configuration, engine.getFunctionFactoryCache()) {
                @Override
                public Function createFunction(FunctionFactoryDescriptor overload, int position, CharSequence name,
                                               ObjList<Function> args, IntList positions, SqlExecutionContext context) throws SqlException {
                    constructions[0]++;
                    final Function function = super.createFunction(overload, position, name, args, positions, context);
                    constructed.add(function);
                    return function;
                }
            });
            final OutputSchema original = new OutputSchema();
            for (int i = 0; i < 48; i++) {
                original.add(i, "unused" + i, ColumnType.INT, true);
            }
            original.add(70, "nt", ColumnType.TIMESTAMP_NANO, true);
            final OutputSchema firstLayout = new OutputSchema().add(70, "nt", ColumnType.TIMESTAMP_NANO, true);
            final OutputSchema secondLayout = new OutputSchema().add(80, "unused", ColumnType.INT, true)
                    .add(70, "nt", ColumnType.TIMESTAMP_NANO, true);
            try (FunctionBindingHarness binder = new FunctionBindingHarness(engine, parser)) {
                final FunctionExpression expression = (FunctionExpression) binder.bind(
                        binary("date_trunc", constant("'nanosecond'"), literal("nt")), original, null, sqlExecutionContext);
                Assert.assertEquals(0, constructions[0]);
                Assert.assertEquals(ColumnType.TIMESTAMP_NANO, expression.getDataType());
                TestUtils.assertEquals("date_trunc(sN)", expression.getSignature());
                try (Function first = binder.instantiate(expression, firstLayout, sqlExecutionContext);
                     Function second = binder.instantiate(expression, secondLayout, sqlExecutionContext)) {
                    Assert.assertSame(constructed.getQuick(0), first);
                    Assert.assertSame(constructed.getQuick(1), second);
                    Assert.assertNotSame(first, second);
                    Assert.assertEquals(2, constructions[0]);
                    Assert.assertEquals(first.getType(), second.getType());
                    Assert.assertTrue(first.isThreadSafe());
                    binder.clear();
                    parser.clear();
                    original.clear();
                    firstLayout.clear();
                    secondLayout.clear();
                    Assert.assertEquals(123_456_789L, first.getTimestamp(timestampRecord(0, 123_456_789L)));
                    Assert.assertEquals(987_654_321L, second.getTimestamp(timestampRecord(1, 987_654_321L)));
                    Assert.assertEquals(Numbers.LONG_NULL, first.getTimestamp(timestampRecord(0, Numbers.LONG_NULL)));
                }
            }
        });
    }

    @Test
    public void testOrderFactsRecordedAtBind() throws Exception {
        assertMemoryLeak(() -> {
            final FunctionParser parser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
            final OutputSchema input = new OutputSchema().add(70, "nt", ColumnType.TIMESTAMP_NANO, true)
                    .add(71, "i", ColumnType.INT, true).add(72, "ts", ColumnType.TIMESTAMP_MICRO, true);
            try (FunctionBindingHarness binder = new FunctionBindingHarness(engine, parser)) {
                // The truncation to the nanosecond builds the timestamp argument itself.
                assertOrderFacts(binder, binary("date_trunc", constant("'nanosecond'"), literal("nt")), input, 1, 1, true);
                assertOrderFacts(binder, binary("date_trunc", constant("'hour'"), literal("nt")), input, 1, 1, false);
                assertOrderFacts(binder, binary("to_str", literal("nt"), constant("'yyyy'")), input, -1, -1, false);
                final ObjList<ExpressionNode> arguments = new ObjList<>();
                arguments.add(constant("'h'"));
                arguments.add(constant("1"));
                arguments.add(literal("ts"));
                assertOrderFacts(binder, call("dateadd", arguments), input, 2, 2, false);
                // The writer accepts nanoseconds through the end of 2261. One hour fits, 101 days do not.
                arguments.setQuick(2, literal("nt"));
                assertOrderFacts(binder, call("dateadd", arguments), input, 2, 2, false);
                arguments.setQuick(0, constant("'d'"));
                arguments.setQuick(1, constant("101"));
                assertOrderFacts(binder, call("dateadd", arguments), input, 2, -1, false);
                arguments.setQuick(0, constant("'h'"));
                // A stride from a column builds no monotonic timestamp function.
                arguments.setQuick(1, literal("i"));
                assertOrderFacts(binder, call("dateadd", arguments), input, -1, -1, false);
                final FunctionExpression equality = (FunctionExpression) binder.bind(binary("=", literal("nt"), literal("nt")), input, null, sqlExecutionContext);
                final FunctionExpression commuted = binder.commuteEquality(equality);
                Assert.assertEquals(-1, commuted.getTimestampArgumentIndex());
                Assert.assertEquals(-1, commuted.getOrderArgumentIndex());
                Assert.assertFalse(commuted.isOrderIdentity());
            }
        });
    }

    @Test
    public void testOrderFactsRecordedAfterSubstitution() throws Exception {
        assertMemoryLeak(() -> {
            final FunctionParser parser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
            final OutputSchema input = new OutputSchema().add(71, "i", ColumnType.INT, true)
                    .add(72, "ts", ColumnType.TIMESTAMP_MICRO, true).add(73, "c", ColumnType.CHAR, true);
            try (FunctionBindingHarness binder = new FunctionBindingHarness(engine, parser)) {
                final BoundExpressionRewriter rewriter = binder.getRewriter();
                final ObjList<ExpressionNode> arguments = new ObjList<>();
                arguments.add(constant("'h'"));
                arguments.add(literal("i"));
                arguments.add(literal("ts"));
                final FunctionExpression dateadd = (FunctionExpression) binder.bind(call("dateadd", arguments), input, null, sqlExecutionContext);
                assertOrderFacts(dateadd, -1, -1, false);
                assertOrderFacts(rewriter.substituteColumnChecked(dateadd, 71, binder.bind(constant("1"), input, null, sqlExecutionContext)), 2, 2, false);
                assertOrderFacts(rewriter.substituteColumnChecked(dateadd, 71, binder.bind(constant("-1"), input, null, sqlExecutionContext)), 2, 2, false);
                // Construction rejects a NULL stride; the declaration records no facts rather than raise that error.
                assertOrderFacts(rewriter.substituteColumnChecked(dateadd, 71, binder.bind(constant("null"), input, null, sqlExecutionContext)), -1, -1, false);
                arguments.setQuick(1, literal("c"));
                final FunctionExpression charStride = (FunctionExpression) binder.bind(call("dateadd", arguments), input, null, sqlExecutionContext);
                assertOrderFacts(charStride, -1, -1, false);
                assertOrderFacts(rewriter.substituteColumnChecked(charStride, 73, binder.bind(constant("'5'"), input, null, sqlExecutionContext)), 2, 2, false);
                // A CHAR that spells no number fails to read as an INT: the declaration records no facts.
                assertOrderFacts(rewriter.substituteColumnChecked(charStride, 73, binder.bind(constant("'a'"), input, null, sqlExecutionContext)), -1, -1, false);
                final FunctionExpression shift = (FunctionExpression) binder.bind(binary("+", literal("ts"), literal("i")), input, null, sqlExecutionContext);
                assertOrderFacts(shift, 0, -1, false);
                assertOrderFacts(rewriter.substituteColumnChecked(shift, 71, binder.bind(constant("3_600_000_000"), input, null, sqlExecutionContext)), 0, 0, false);
                // A shift past the largest designated timestamp may overflow, so the call keeps no order.
                assertOrderFacts(rewriter.substituteColumnChecked(shift, 71, binder.bind(constant("9_223_372_036_854_775_807"), input, null, sqlExecutionContext)), 0, -1, false);
                assertOrderFacts(rewriter.substituteColumnChecked(shift, 72, binder.bind(cast(constant("0"), "timestamp"), input, null, sqlExecutionContext)), 0, -1, false);
            }
        });
    }

    @Test
    public void testComparisonsDeclareTemporalReadings() {
        // ts < x holds for every ts before x, so a finer x reads as the first ts not before it, and x < ts as the last
        // ts not after it; = and != hold for an exact x only, and BETWEEN takes its bounds in either order.
        final String[] operators = {"<", "<=", ">", ">=", "=", "!=", "<>"};
        final TemporalReading[] rightReadings = {
                TemporalReading.CEIL, TemporalReading.FLOOR, TemporalReading.FLOOR, TemporalReading.CEIL,
                TemporalReading.EXACT, TemporalReading.EXACT, TemporalReading.EXACT
        };
        final TemporalReading[] leftReadings = {
                TemporalReading.FLOOR, TemporalReading.CEIL, TemporalReading.CEIL, TemporalReading.FLOOR,
                TemporalReading.EXACT, TemporalReading.EXACT, TemporalReading.EXACT
        };
        for (int type : new int[]{ColumnType.TIMESTAMP, ColumnType.DATE}) {
            for (int i = 0; i < operators.length; i++) {
                final FunctionFactory factory = comparisonFactory(operators[i], type, 2);
                Assert.assertEquals(operators[i], 1, factory.getComparedTimestampIndex(0));
                Assert.assertEquals(operators[i], 0, factory.getComparedTimestampIndex(1));
                Assert.assertEquals(operators[i] + " right", rightReadings[i], factory.getTemporalReading(1));
                Assert.assertEquals(operators[i] + " left", leftReadings[i], factory.getTemporalReading(0));
            }
        }
        final FunctionFactory between = comparisonFactory("between", ColumnType.TIMESTAMP, 3);
        Assert.assertEquals(-1, between.getComparedTimestampIndex(0));
        Assert.assertEquals(0, between.getComparedTimestampIndex(1));
        Assert.assertEquals(0, between.getComparedTimestampIndex(2));
        Assert.assertEquals(TemporalReading.SYMMETRIC, between.getTemporalReading(1));
        Assert.assertEquals(TemporalReading.SYMMETRIC, between.getTemporalReading(2));
        Assert.assertEquals(-1, comparisonFactory("dateadd", ColumnType.TIMESTAMP, 3).getComparedTimestampIndex(1));
    }

    @Test
    public void testTemporalTextConversionRecordedInBoundTree() throws Exception {
        assertMemoryLeak(() -> {
            final FunctionParser parser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
            final OutputSchema input = new OutputSchema().add(70, "nt", ColumnType.TIMESTAMP_NANO, true)
                    .add(72, "ts", ColumnType.TIMESTAMP_MICRO, true).add(74, "d", ColumnType.DATE, true)
                    .add(75, "s", ColumnType.STRING, true);
            bindVariableService.clear();
            bindVariableService.setStr("s", "2024-01-02T00:00:00.0000005");
            bindVariableService.setVarchar("e", new Utf8String("2024-01-03"));
            try (FunctionBindingHarness binder = new FunctionBindingHarness(engine, parser)) {
                final FunctionExpression lt = (FunctionExpression) binder.bind(binary("<", literal("ts"), parameter(":s", 5)), input, null, sqlExecutionContext);
                assertConversion(lt.argumentAt(1), TemporalReading.CEIL, ColumnType.STRING, ColumnType.TIMESTAMP_MICRO, 5);
                assertOrderFacts(lt, -1, -1, false);
                try (Function function = binder.instantiate(lt, input, sqlExecutionContext)) {
                    function.init(null, sqlExecutionContext);
                    Assert.assertTrue(function.getBool(timestampRecord(1, 1_704_153_600_000_000L)));
                    Assert.assertFalse(function.getBool(timestampRecord(1, 1_704_153_600_000_001L)));
                }

                final ObjList<Function> text = new ObjList<>();
                text.add(TimestampColumn.newInstance(1, ColumnType.TIMESTAMP_MICRO));
                text.add(bindVariableService.getFunction(":s"));
                Assert.assertFalse(FunctionResolver.isTemporalTextConverted(lt.getOverload(), text));
                text.setQuick(1, TimestampConstant.newInstance(1_704_153_600_000_001L, ColumnType.TIMESTAMP_MICRO));
                Assert.assertTrue(FunctionResolver.isTemporalTextConverted(lt.getOverload(), text));

                final FunctionExpression gt = (FunctionExpression) binder.bind(binary("<", parameter(":s", 0), literal("nt")), input, null, sqlExecutionContext);
                assertConversion(gt.argumentAt(0), TemporalReading.FLOOR, ColumnType.STRING, ColumnType.TIMESTAMP_NANO, 0);

                final FunctionExpression date = (FunctionExpression) binder.bind(binary("<", literal("d"), parameter(":e", 4)), input, null, sqlExecutionContext);
                assertConversion(date.argumentAt(1), TemporalReading.CEIL, ColumnType.VARCHAR, ColumnType.DATE, 4);

                final ObjList<ExpressionNode> arguments = new ObjList<>();
                arguments.add(literal("ts"));
                arguments.add(parameter(":s", 11));
                arguments.add(parameter(":e", 14));
                final FunctionExpression between = (FunctionExpression) binder.bind(call("between", arguments), input, null, sqlExecutionContext);
                assertConversion(between.argumentAt(1), TemporalReading.SYMMETRIC, ColumnType.STRING, ColumnType.TIMESTAMP_MICRO, 11);
                assertConversion(between.argumentAt(2), TemporalReading.SYMMETRIC, ColumnType.VARCHAR, ColumnType.TIMESTAMP_MICRO, 14);

                arguments.clear();
                arguments.add(constant("'h'"));
                arguments.add(constant("1"));
                arguments.add(parameter(":s", 16));
                final FunctionExpression dateadd = (FunctionExpression) binder.bind(call("dateadd", arguments), input, null, sqlExecutionContext);
                assertConversion(dateadd.argumentAt(2), null, ColumnType.STRING, ColumnType.TIMESTAMP_NANO, 16);
                Assert.assertEquals(ColumnType.TIMESTAMP_NANO, dateadd.getDataType());
                assertOrderFacts(dateadd, 2, 2, false);

                // the text of a column converts on every row, with the comparison's reading, where the comparison binds
                final FunctionExpression column = (FunctionExpression) binder.bind(binary("<", literal("ts"), literal("s", 9)), input, null, sqlExecutionContext);
                final FunctionExpression columnText = (FunctionExpression) column.argumentAt(1);
                Assert.assertTrue(columnText.isConversion());
                Assert.assertSame(TemporalTextFunctionFactory.of(ColumnType.STRING, ColumnType.TIMESTAMP_MICRO, TemporalReading.CEIL),
                        columnText.getOverload());
                Assert.assertTrue(columnText.argumentAt(0) instanceof ColumnExpression);
                Assert.assertEquals(columnText.argumentAt(0).getFunctionFlags(), columnText.getFunctionFlags());
                Assert.assertEquals(9, columnText.getPosition());
                // a substitution lands inside that conversion, which reads the bind variable once per cursor
                final BoundExpressionRewriter rewriter = binder.getRewriter();
                final FunctionExpression substituted = (FunctionExpression) rewriter.substituteColumnChecked(column, 75,
                        binder.bind(parameter(":s", 7), input, null, sqlExecutionContext));
                assertConversion(substituted.argumentAt(1), TemporalReading.CEIL, ColumnType.STRING, ColumnType.TIMESTAMP_MICRO, 9);
                final FunctionExpression copied = (FunctionExpression) rewriter.copy(substituted);
                assertConversion(copied.argumentAt(1), TemporalReading.CEIL, ColumnType.STRING, ColumnType.TIMESTAMP_MICRO, 9);
                // and the constant once, where it is built, as the literal reads: '2024-01' is its first instant
                final BoundExpression month = binder.bind(constant("'2024-01'"), input, null, sqlExecutionContext);
                final FunctionExpression constantText = (FunctionExpression) rewriter.substituteColumnChecked(column, 75, month);
                final FunctionExpression textConversion = (FunctionExpression) constantText.argumentAt(1);
                Assert.assertTrue(textConversion.isConversion());
                Assert.assertSame(columnText.getOverload(), textConversion.getOverload());
                Assert.assertTrue(textConversion.argumentAt(0) instanceof ConstantExpression);
                Assert.assertEquals(BoundExpression.CONSTANT, month.getFunctionFlags() & BoundExpression.CONSTANT);
                Assert.assertEquals(month.getFunctionFlags(), textConversion.getFunctionFlags());
                try (Function function = binder.instantiate(constantText, input, sqlExecutionContext)) {
                    function.init(null, sqlExecutionContext);
                    Assert.assertTrue(function.getBool(timestampRecord(1, 1_704_067_199_999_999L)));
                    Assert.assertFalse(function.getBool(timestampRecord(1, 1_704_067_200_000_000L)));
                }
                // a parameter no comparison reads receives constant text as it is, and converts it as it converts a
                // literal
                arguments.clear();
                arguments.add(constant("'h'"));
                arguments.add(constant("1"));
                arguments.add(literal("s"));
                final FunctionExpression shift = (FunctionExpression) binder.bind(call("dateadd", arguments), input, null, sqlExecutionContext);
                final FunctionExpression shiftedText = (FunctionExpression) rewriter.substituteColumnChecked(shift, 75,
                        binder.bind(constant("'2024-01'"), input, null, sqlExecutionContext));
                Assert.assertTrue(shiftedText.argumentAt(2) instanceof ConstantExpression);
                final FunctionExpression copiedText = (FunctionExpression) rewriter.copy(constantText);
                Assert.assertSame(textConversion.getOverload(), ((FunctionExpression) copiedText.argumentAt(1)).getOverload());
                try (Function function = binder.instantiate(substituted, input, sqlExecutionContext)) {
                    function.init(null, sqlExecutionContext);
                    Assert.assertTrue(function.getBool(timestampRecord(1, 1_704_153_600_000_000L)));
                    Assert.assertFalse(function.getBool(timestampRecord(1, 1_704_153_600_000_001L)));
                }
            }
        });
    }

    @Test
    public void testTimestampOffsetDeclaredByItsFactory() throws Exception {
        assertMemoryLeak(() -> {
            final FunctionParser parser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
            final OutputSchema input = new OutputSchema()
                    .add(71, "i", ColumnType.INT, true)
                    .add(72, "ts", ColumnType.TIMESTAMP_MICRO, true)
                    .add(73, "u", ColumnType.CHAR, true);
            final ObjList<ExpressionNode> arguments = new ObjList<>();
            arguments.add(constant("'h'"));
            arguments.add(constant("-1"));
            arguments.add(literal("ts"));
            for (String name : new String[]{"dateadd", "DateAdd"}) {
                final ExpressionNode dateadd = call(name, arguments);
                final TimestampOffsetFunctionFactory offset = TimestampOffsetFunctionFactory.of(engine.getFunctionFactoryCache(), dateadd);
                Assert.assertNotNull(name, offset);
                Assert.assertEquals("'h'", TimestampOffsetFunctionFactory.argument(dateadd, offset.getOffsetUnitIndex()).token);
                Assert.assertEquals("-1", TimestampOffsetFunctionFactory.argument(dateadd, offset.getOffsetStrideIndex()).token);
                Assert.assertEquals("ts", TimestampOffsetFunctionFactory.argument(dateadd, offset.getOffsetTimestampIndex()).token);
            }
            try (FunctionBindingHarness binder = new FunctionBindingHarness(engine, parser)) {
                final FunctionExpression bound = (FunctionExpression) binder.bind(call("dateadd", arguments), input, null, sqlExecutionContext);
                Assert.assertNotNull(TimestampOffsetFunctionFactory.of(bound));
                Assert.assertTrue(TimestampOffsetFunctionFactory.isProjectedOffset(bound));

                final FunctionExpression nonOffset = (FunctionExpression) binder.bind(binary("+", literal("ts"), literal("i")), input, null, sqlExecutionContext);
                Assert.assertNull(TimestampOffsetFunctionFactory.of(nonOffset));
                Assert.assertFalse(TimestampOffsetFunctionFactory.isProjectedOffset(nonOffset));

                final ObjList<ExpressionNode> dynamicUnitArgs = new ObjList<>();
                dynamicUnitArgs.add(literal("u"));
                dynamicUnitArgs.add(constant("-1"));
                dynamicUnitArgs.add(literal("ts"));
                Assert.assertFalse(TimestampOffsetFunctionFactory.isProjectedOffset(
                        (FunctionExpression) binder.bind(call("dateadd", dynamicUnitArgs), input, null, sqlExecutionContext)));

                final ObjList<ExpressionNode> dynamicStrideArgs = new ObjList<>();
                dynamicStrideArgs.add(constant("'h'"));
                dynamicStrideArgs.add(literal("i"));
                dynamicStrideArgs.add(literal("ts"));
                Assert.assertFalse(TimestampOffsetFunctionFactory.isProjectedOffset(
                        (FunctionExpression) binder.bind(call("dateadd", dynamicStrideArgs), input, null, sqlExecutionContext)));

                final ObjList<ExpressionNode> constTimestampArgs = new ObjList<>();
                constTimestampArgs.add(constant("'h'"));
                constTimestampArgs.add(constant("-1"));
                constTimestampArgs.add(call("now", new ObjList<>()));
                Assert.assertFalse(TimestampOffsetFunctionFactory.isProjectedOffset(
                        (FunctionExpression) binder.bind(call("dateadd", constTimestampArgs), input, null, sqlExecutionContext)));

                final ObjList<BoundExpression> nonColumnArgs = new ObjList<>();
                nonColumnArgs.add(bound.argumentAt(0));
                nonColumnArgs.add(bound.argumentAt(1));
                nonColumnArgs.add(ConstantExpression.FACTORY.newInstance().ofTimestamp(0L, ColumnType.TIMESTAMP_MICRO, 0));
                Assert.assertFalse(TimestampOffsetFunctionFactory.isProjectedOffset(
                        FunctionExpression.FACTORY.newInstance().of(bound, nonColumnArgs, bound.getFunctionFlags())));

                final ObjList<ExpressionNode> nestedArgs = new ObjList<>();
                nestedArgs.add(constant("'h'"));
                nestedArgs.add(constant("2"));
                nestedArgs.add(call("dateadd", arguments));
                final FunctionExpression nested = (FunctionExpression) binder.bind(call("dateadd", nestedArgs), input, null, sqlExecutionContext);
                Assert.assertFalse(TimestampOffsetFunctionFactory.isProjectedOffset(nested));
                ((FunctionExpression) nested.argumentAt(2)).markProjectedOffset();
                Assert.assertTrue(TimestampOffsetFunctionFactory.isProjectedOffset(nested));
            }
            // The time zone overload adds its stride in local time, and declares no offset.
            arguments.add(constant("'Europe/Berlin'"));
            Assert.assertNull(TimestampOffsetFunctionFactory.of(engine.getFunctionFactoryCache(), call("dateadd", arguments)));
            Assert.assertNull(TimestampOffsetFunctionFactory.of(engine.getFunctionFactoryCache(), literal("dateadd")));
            Assert.assertNull(TimestampOffsetFunctionFactory.of(engine.getFunctionFactoryCache(), null));
        });
    }

    /**
     * The overload of the name whose last argument has the type's tag, among those with the argument count.
     */
    private static FunctionFactoryDescriptor overload(String name, String signature) {
        final ObjList<FunctionFactoryDescriptor> overloads = engine.getFunctionFactoryCache().getOverloadList(name);
        for (int i = 0, n = overloads.size(); i < n; i++) {
            if (signature.equals(overloads.getQuick(i).getFactory().getSignature())) {
                return overloads.getQuick(i);
            }
        }
        throw new AssertionError("no overload " + signature);
    }

    private static IntList positions() {
        final IntList positions = new IntList();
        positions.add(7);
        positions.add(10);
        return positions;
    }

    private static ObjList<Function> textArguments(String text) {
        final ObjList<Function> args = new ObjList<>();
        args.add(new StrConstant(text));
        args.add(new StrConstant("yyyy"));
        return args;
    }

    private static FunctionFactory comparisonFactory(String name, int type, int argCount) {
        final ObjList<FunctionFactoryDescriptor> overloads = engine.getFunctionFactoryCache().getOverloadList(name);
        for (int i = 0, n = overloads.size(); i < n; i++) {
            final FunctionFactoryDescriptor overload = overloads.getQuick(i);
            if (overload.getSigArgCount() == argCount
                    && FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(argCount - 1)) == ColumnType.tagOf(type)
                    && (argCount != 2 || FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(0)) == ColumnType.tagOf(type))) {
                return overload.getFactory();
            }
        }
        throw new AssertionError("no overload of " + name + " over " + ColumnType.nameOf(type));
    }

    private static void assertConversion(BoundExpression expression, TemporalReading reading, int textType, int type, int position) {
        final FunctionExpression call = (FunctionExpression) expression;
        Assert.assertTrue(call.isConversion());
        Assert.assertSame(TemporalTextFunctionFactory.of(textType, type, reading), call.getOverload());
        Assert.assertEquals(type, call.getDataType());
        Assert.assertEquals(position, call.getPosition());
        Assert.assertEquals(BoundExpression.RUNTIME_CONSTANT | BoundExpression.NON_DETERMINISTIC | BoundExpression.STABLE_WITHIN_EXECUTION,
                call.getFunctionFlags());
        final BindVariableExpression text = (BindVariableExpression) call.argumentAt(0);
        Assert.assertEquals(textType, text.getDataType());
        Assert.assertEquals(type, ((TypeExpression) call.argumentAt(1)).getDataType());
        assertOrderFacts(call, -1, -1, false);
    }

    private static void assertOrderFacts(BoundExpression expression, int timestampIndex, int orderIndex, boolean isIdentity) {
        final FunctionExpression call = (FunctionExpression) expression;
        Assert.assertEquals(timestampIndex, call.getTimestampArgumentIndex());
        Assert.assertEquals(orderIndex, call.getOrderArgumentIndex());
        Assert.assertEquals(isIdentity, call.isOrderIdentity());
    }

    private static void assertOrderFacts(FunctionBindingHarness binder, ExpressionNode node, OutputSchema input, int timestampIndex,
                                         int orderIndex, boolean isIdentity) throws SqlException {
        final FunctionExpression call = (FunctionExpression) binder.bind(node, input, null, sqlExecutionContext);
        Assert.assertEquals(timestampIndex, call.getTimestampArgumentIndex());
        Assert.assertEquals(orderIndex, call.getOrderArgumentIndex());
        Assert.assertEquals(isIdentity, call.isOrderIdentity());
    }

    private static void assertElementIntervals(BoundExpression element, int timestampType, long lo, long hi) {
        final IntervalSearch search = ((ConstantExpression) element).getIntervalSearch();
        Assert.assertNotNull(search);
        Assert.assertEquals(timestampType, search.getTimestampType());
        Assert.assertNull(search.getCompiledExpr());
        final LongList intervals = search.getIntervals();
        Assert.assertNotNull(intervals);
        Assert.assertEquals(2, intervals.size());
        Assert.assertEquals(lo, intervals.getQuick(0));
        Assert.assertEquals(hi, intervals.getQuick(1));
    }

    private static Record dateRecord(int expectedIndex, long value) {
        return new Record() {
            @Override
            public long getDate(int columnIndex) {
                Assert.assertEquals(expectedIndex, columnIndex);
                return value;
            }
        };
    }

    private static boolean isConversion(BoundExpression expression) {
        return expression instanceof FunctionExpression call && call.isConversion();
    }

    private static Record timestampRecord(int expectedIndex, long value) {
        return new Record() {
            @Override
            public long getTimestamp(int columnIndex) {
                Assert.assertEquals(expectedIndex, columnIndex);
                return value;
            }
        };
    }
}
