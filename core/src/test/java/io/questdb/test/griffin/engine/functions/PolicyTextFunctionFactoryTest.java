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

package io.questdb.test.griffin.engine.functions;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.PolicyTextFunctionFactory;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.VarcharFunction;
import io.questdb.griffin.engine.functions.columns.IntColumn;
import io.questdb.griffin.engine.functions.columns.StrColumn;
import io.questdb.griffin.engine.functions.columns.SymbolColumn;
import io.questdb.griffin.engine.functions.columns.VarcharColumn;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.std.IntList;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class PolicyTextFunctionFactoryTest extends AbstractCairoTest {
    private static final String[] TEXTS = {
            null, "", "a", "ab", "\u00e9", "\ud83d\ude00", "0", "1", "-1", "127", "128", "-128", "-129", "32767", "32768",
            "-32769", "2147483647", "2147483648", "-2147483647", "-2147483648", "9223372036854775807",
            "9223372036854775808", "1_000", "1.5", "-0.0", "1e39", "1e309", "NaN", "Infinity",
            "2024-01-01T00:00:00.000000Z", "2024-01-01T00:00:00.123456789Z", "1704067200000000000", "2024-01-01 Z",
            "2024-01-01 EST", "3000-01-01 00:00:00+00", "3000-01-01T00:00:00Z", "not a value"
    };
    private static final int[] TYPES = {
            ColumnType.TIMESTAMP_NANO, ColumnType.DATE, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT,
            ColumnType.LONG, ColumnType.FLOAT, ColumnType.DOUBLE
    };

    @Test
    public void testConvertsTextAsTheGetterOfTheText() {
        // A conversion reads each text as the getter of the text function reads it, and the text the getter rejects
        // as the getter reads NULL text. Each target type sees text the getter rejects and text it accepts.
        for (int type : TYPES) {
            int rejected = 0;
            int accepted = 0;
            for (String text : TEXTS) {
                for (Function function : new Function[]{
                        StrConstant.newInstance(text),
                        text == null ? VarcharConstant.NULL : new VarcharConstant(text),
                        SymbolConstant.newInstance(text)
                }) {
                    if (ColumnType.isSymbol(function.getType()) && !isSymbolConverted(type)) {
                        continue;
                    }
                    final Function conversion = PolicyTextFunctionFactory.convert(function, type);
                    Assert.assertEquals(type, conversion.getType());
                    // the conversion owns the text, which it initializes and closes as a unary function does
                    Assert.assertSame(function, ((UnaryFunction) conversion).getArg());
                    long expected;
                    try {
                        expected = read(function, type);
                        accepted++;
                    } catch (ImplicitCastException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                        expected = read(nullOf(function), type);
                        rejected++;
                    }
                    Assert.assertEquals(ColumnType.nameOf(type) + " of " + ColumnType.nameOf(function.getType()) + " `" + text + '`',
                            expected, read(conversion, type));
                    planSink.clear();
                    conversion.toPlan(planSink);
                    final String plan = planSink.getSink().toString();
                    planSink.clear();
                    function.toPlan(planSink);
                    TestUtils.assertEquals(planSink.getSink(), plan);
                }
            }
            Assert.assertTrue(ColumnType.nameOf(type), rejected > 0);
            Assert.assertTrue(ColumnType.nameOf(type), accepted > 0);
        }
    }

    @Test
    public void testConvertsVarcharThatIsNoUtf8() {
        // a VARCHAR conversion reads bytes that are no UTF-8 as the getter does, rejecting them as text of no character
        final Function text = varchar(new Utf8String(new byte[]{(byte) 0xC3}, false));
        Assert.assertThrows(ImplicitCastException.class, () -> text.getChar(null));
        Assert.assertEquals(0, PolicyTextFunctionFactory.convert(text, ColumnType.CHAR).getChar(null));
        final Function twoBytes = varchar(new Utf8String(new byte[]{(byte) 0xC3, (byte) 0xA9}, false));
        Assert.assertEquals('\u00e9', twoBytes.getChar(null));
        Assert.assertEquals('\u00e9', PolicyTextFunctionFactory.convert(twoBytes, ColumnType.CHAR).getChar(null));
    }

    @Test
    public void testReadsTextBeyondTheRangeOfTimestampNs() throws NumericException {
        // a PostgreSQL date form that a DATE holds and a TIMESTAMP_NS does not is rejected only for the latter
        final Function text = new StrConstant("3000-01-01 00:00:00+00");
        Assert.assertEquals(32_503_680_000_000L, PolicyTextFunctionFactory.convert(text, ColumnType.DATE).getDate(null));
        Assert.assertThrows(ImplicitCastException.class, () -> text.getTimestamp(null));
        Assert.assertEquals(Long.MIN_VALUE, PolicyTextFunctionFactory.convert(text, ColumnType.TIMESTAMP_NANO).getTimestamp(null));
        Assert.assertEquals(Long.MIN_VALUE, NanosTimestampDriver.INSTANCE.fromDateChecked(Long.MIN_VALUE));
        Assert.assertEquals(1_000_000L, NanosTimestampDriver.INSTANCE.fromDateChecked(1));
        Assert.assertThrows(NumericException.class, () -> NanosTimestampDriver.INSTANCE.fromDateChecked(32_503_680_000_000L));
        Assert.assertThrows(NumericException.class, () -> NanosTimestampDriver.INSTANCE.fromDateChecked(-32_503_680_000_000L));
    }

    @Test
    public void testTypeAPolicyConvertsTextTo() throws SqlException {
        // A policy converts text that is no constant, of a parameter of a type whose getter of the text rejects text,
        // and that a SYMBOL function implements for a symbol; it leaves any other argument as it is.
        final FunctionResolver resolver = new FunctionParser(configuration, engine.getFunctionFactoryCache()).getFunctionResolver();
        final Function str = new StrColumn(0);
        final Function varchar = new VarcharColumn(0);
        final Function symbol = new SymbolColumn(0, true);
        final String[][] cases = {
                {"N", "TIMESTAMP_NS", "TIMESTAMP_NS", "TIMESTAMP_NS"},
                {"M", "DATE", "DATE", null},
                {"B", "BYTE", "BYTE", null},
                {"E", "SHORT", "SHORT", null},
                {"A", "CHAR", "CHAR", null},
                {"I", "INT", "INT", null},
                {"L", "LONG", "LONG", "LONG"},
                {"F", "FLOAT", "FLOAT", null},
                {"D", "DOUBLE", "DOUBLE", "DOUBLE"},
                {"S", null, null, null},
                {"T", null, null, null},
                {"D[]", null, null, null},
                {"NC", null, null, null}
        };
        for (String[] c : cases) {
            final FunctionFactoryDescriptor descriptor = descriptor("probe(" + c[0] + ")");
            final Function[] texts = {str, varchar, symbol};
            for (int i = 0; i < texts.length; i++) {
                final int type = resolver.policyTextType(descriptor, 0, texts[i]);
                Assert.assertEquals(c[0] + ' ' + ColumnType.nameOf(texts[i].getType()), c[i + 1] == null ? ColumnType.UNDEFINED : ColumnType.typeOf(c[i + 1]), type);
            }
        }
        final FunctionFactoryDescriptor timestamp = descriptor("probe(N)");
        Assert.assertEquals(ColumnType.UNDEFINED, resolver.policyTextType(timestamp, 1, str));
        Assert.assertEquals(ColumnType.UNDEFINED, resolver.policyTextType(timestamp, 0, new StrConstant("2024-01-01")));
        Assert.assertEquals(ColumnType.UNDEFINED, resolver.policyTextType(timestamp, 0, IntColumn.newInstance(0)));
    }

    private static FunctionFactoryDescriptor descriptor(String signature) throws SqlException {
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

    private static boolean isSymbolConverted(int type) {
        return type == ColumnType.TIMESTAMP_NANO || type == ColumnType.LONG || type == ColumnType.DOUBLE;
    }

    private static Function nullOf(Function text) {
        return switch (ColumnType.tagOf(text.getType())) {
            case ColumnType.VARCHAR -> VarcharConstant.NULL;
            case ColumnType.SYMBOL -> SymbolConstant.NULL;
            default -> StrConstant.NULL;
        };
    }

    private static Function varchar(Utf8Sequence value) {
        return new VarcharFunction() {
            @Override
            public Utf8Sequence getVarcharA(Record rec) {
                return value;
            }

            @Override
            public Utf8Sequence getVarcharB(Record rec) {
                return value;
            }
        };
    }

    private static long read(Function function, int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.TIMESTAMP -> function.getTimestamp(null);
            case ColumnType.DATE -> function.getDate(null);
            case ColumnType.BYTE -> function.getByte(null);
            case ColumnType.SHORT -> function.getShort(null);
            case ColumnType.CHAR -> function.getChar(null);
            case ColumnType.INT -> function.getInt(null);
            case ColumnType.LONG -> function.getLong(null);
            case ColumnType.FLOAT -> Float.floatToIntBits(function.getFloat(null));
            case ColumnType.DOUBLE -> Double.doubleToLongBits(function.getDouble(null));
            default -> throw new AssertionError(ColumnType.nameOf(type));
        };
    }
}
