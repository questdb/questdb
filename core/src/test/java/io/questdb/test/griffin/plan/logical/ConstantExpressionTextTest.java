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

package io.questdb.test.griffin.plan.logical;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.Decimals;
import io.questdb.std.Long256Impl;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import org.junit.Assert;
import org.junit.Test;

import java.util.function.Supplier;

/**
 * Pins the text of a bound constant in each of its renderings: the text of a text constant
 * ({@link ConstantExpression#getText()}), the characters of a text or CHAR constant
 * ({@link ConstantExpression#getChars()}), the text {@code =} compares with a SYMBOL by
 * ({@link ConstantExpression#getSymbolKeyText()}) and the SQL string literal that spells a text
 * ({@link ConstantExpression#putSqlLiteral}), over every constant type.
 */
public class ConstantExpressionTextTest {
    private static final String FOUR_BYTE = new String(Character.toChars(0x1D11E));
    private static final String MULTI_BYTE = "é中" + FOUR_BYTE;

    @Test
    public void testEveryConstantType() {
        // type, getText(), getChars(), getSymbolKeyText(); null stands for a null result
        assertText(new ConstantExpression().ofString("abc", 0), "abc", "abc", "abc");
        assertText(new ConstantExpression().ofString("", 0), "", "", "");
        assertText(new ConstantExpression().ofString("it's", 0), "it's", "it's", "it's");
        assertText(new ConstantExpression().ofString(MULTI_BYTE, 0), MULTI_BYTE, MULTI_BYTE, MULTI_BYTE);
        assertText(new ConstantExpression().ofString(null, 0), null, null, null);

        assertText(new ConstantExpression().ofVarchar(new Utf8String("abc"), 0), "abc", "abc", "abc");
        assertText(new ConstantExpression().ofVarchar(new Utf8String(""), 0), "", "", "");
        assertText(new ConstantExpression().ofVarchar(new Utf8String(MULTI_BYTE), 0), MULTI_BYTE, MULTI_BYTE, MULTI_BYTE);
        assertText(new ConstantExpression().ofVarchar(null, 0), null, null, null);

        assertText(new ConstantExpression().ofSymbol("sym", 0), "sym", "sym", "sym");
        assertText(new ConstantExpression().ofSymbol(null, 0), null, null, null);

        // a CHAR has characters but no text, and = compares it with a SYMBOL by its character code instead
        assertText(new ConstantExpression().ofChar('a', 0), null, "a", null);
        assertText(new ConstantExpression().ofChar('\'', 0), null, "'", null);
        assertText(new ConstantExpression().ofChar('é', 0), null, "é", null);
        // a CHAR NULL is the NULL character
        assertText(new ConstantExpression().ofChar((char) 0, 0), null, "\u0000", null);

        // an integer reads as its decimal text; BYTE and SHORT have no NULL
        assertText(new ConstantExpression().ofByte(Byte.MIN_VALUE, 0), null, null, "-128");
        assertText(new ConstantExpression().ofByte((byte) 0, 0), null, null, "0");
        assertText(new ConstantExpression().ofByte(Byte.MAX_VALUE, 0), null, null, "127");
        assertText(new ConstantExpression().ofShort(Short.MIN_VALUE, 0), null, null, "-32768");
        assertText(new ConstantExpression().ofShort(Short.MAX_VALUE, 0), null, null, "32767");
        assertText(new ConstantExpression().ofInt(Numbers.INT_NULL, 0), null, null, null);
        assertText(new ConstantExpression().ofInt(Numbers.INT_NULL + 1, 0), null, null, "-2147483647");
        assertText(new ConstantExpression().ofInt(-1, 0), null, null, "-1");
        assertText(new ConstantExpression().ofInt(0, 0), null, null, "0");
        assertText(new ConstantExpression().ofInt(Integer.MAX_VALUE, 0), null, null, "2147483647");
        assertText(new ConstantExpression().ofLong(Numbers.LONG_NULL, 0), null, null, null);
        assertText(new ConstantExpression().ofLong(Numbers.LONG_NULL + 1, 0), null, null, "-9223372036854775807");
        assertText(new ConstantExpression().ofLong(0, 0), null, null, "0");
        assertText(new ConstantExpression().ofLong(Long.MAX_VALUE, 0), null, null, "9223372036854775807");

        // no other type has text
        assertText(new ConstantExpression().ofNull(0), null, null, null);
        assertText(new ConstantExpression().ofBoolean(true, 0), null, null, null);
        assertText(new ConstantExpression().ofBoolean(false, 0), null, null, null);
        assertText(new ConstantExpression().ofDouble(1.5, 0), null, null, null);
        assertText(new ConstantExpression().ofDouble(Double.NaN, 0), null, null, null);
        assertText(new ConstantExpression().ofFloat(1.5f, 0).withLiteralText("1.5"), null, null, null);
        assertText(new ConstantExpression().ofTimestamp(0, ColumnType.TIMESTAMP_MICRO, 0), null, null, null);
        final ConstantExpression timestampText = new ConstantExpression().ofTimestamp(0, ColumnType.TIMESTAMP_NANO, 0);
        timestampText.withTimestampText("1970-01-01");
        assertText(timestampText, null, null, null);
        assertText(new ConstantExpression().ofTimestamp(Numbers.LONG_NULL, ColumnType.TIMESTAMP_MICRO, 0), null, null, null);
        assertText(new ConstantExpression().ofDate(0, 0), null, null, null);
        assertText(new ConstantExpression().ofIPv4(1, 0), null, null, null);
        assertText(new ConstantExpression().ofUuid(1, 2, 0), null, null, null);
        assertText(new ConstantExpression().ofLong128(1, 2, 0), null, null, null);
        assertText(new ConstantExpression().ofLong256(new Long256Impl(), 0), null, null, null);
        assertText(new ConstantExpression().ofGeoHash(1, ColumnType.getGeoHashTypeWithBits(5), 0), null, null, null);
        assertText(new ConstantExpression().ofDecimal(ColumnType.getDecimalType(18, 2), 0, 0, 0, 150, 0), null, null, null);
        assertText(new ConstantExpression().ofInterval(0, 1, ColumnType.INTERVAL_TIMESTAMP_MICRO, 0), null, null, null);
        assertText(new ConstantExpression().ofBinaryNull(0), null, null, null);
    }

    @Test
    public void testPutSqlLiteral() {
        assertSqlLiteral("''", "");
        assertSqlLiteral("'abc'", "abc");
        assertSqlLiteral("'it''s'", "it's");
        assertSqlLiteral("''''", "'");
        assertSqlLiteral("''''''", "''");
        assertSqlLiteral("'a''b''c'", "a'b'c");
        assertSqlLiteral("'\"'", "\"");
        assertSqlLiteral("'" + MULTI_BYTE + "'", MULTI_BYTE);
        // the sink keeps what it held before
        final StringSink sink = new StringSink();
        sink.put("x=");
        ConstantExpression.putSqlLiteral(sink, "y");
        Assert.assertEquals("x='y'", sink.toString());
    }

    @Test
    public void testTextOutlivesOtherConstants() {
        // Each constant formats into a sink of its own, so the text of one stays valid while another formats its own:
        // a key set borrows the text of every key constant without copying it.
        final ConstantExpression one = new ConstantExpression().ofInt(1, 0);
        final ConstantExpression two = new ConstantExpression().ofLong(-2, 0);
        final ConstantExpression a = new ConstantExpression().ofChar('a', 0);
        final ConstantExpression b = new ConstantExpression().ofChar('b', 0);
        final ConstantExpression nonAscii = new ConstantExpression().ofVarchar(new Utf8String(MULTI_BYTE), 0);
        final CharSequence oneText = one.getSymbolKeyText();
        final CharSequence aChars = a.getChars();
        final CharSequence nonAsciiText = nonAscii.getText();
        Assert.assertEquals("-2", two.getSymbolKeyText().toString());
        Assert.assertEquals("b", b.getChars().toString());
        Assert.assertEquals("1", oneText.toString());
        Assert.assertEquals("a", aChars.toString());
        Assert.assertEquals(MULTI_BYTE, nonAsciiText.toString());
        // asking again gives the same text
        Assert.assertEquals("1", one.getSymbolKeyText().toString());
        Assert.assertEquals("a", a.getChars().toString());
        Assert.assertEquals(MULTI_BYTE, nonAscii.getChars().toString());
        Assert.assertEquals(MULTI_BYTE, nonAscii.getSymbolKeyText().toString());
    }

    @Test
    public void testAllConstantTypesMatchRuntimeFunction() {
        final ObjList<ConstantExpression> cases = buildAllCases();
        for (int i = 0, n = cases.size(); i < n; i++) {
            final ConstantExpression c = cases.getQuick(i);
            final Function f = FunctionInstantiator.constantFunction(c);
            final String label = describe(c);

            Assert.assertEquals(label + " type", f.getType(), c.getDataType());
            Assert.assertEquals(label + " isNull", f.isNullConstant(), c.isNull());
            assertSameOutcome(label + " getBool", () -> f.getBool(null), c::getBool);
            assertSameOutcome(label + " getByte", () -> f.getByte(null), c::getByte);
            assertSameOutcome(label + " getShort", () -> f.getShort(null), c::getShort);
            assertSameOutcome(label + " getChar", () -> f.getChar(null), c::getChar);
            assertSameOutcome(label + " getInt", () -> f.getInt(null), c::getInt);
            assertSameOutcome(label + " getLong", () -> f.getLong(null), c::getLong);
            assertSameFloatOutcome(label + " getFloat", () -> f.getFloat(null), c::getFloat);
            assertSameDoubleOutcome(label + " getDouble", () -> f.getDouble(null), c::getDouble);
            assertSameOutcome(label + " getDate", () -> f.getDate(null), c::getDate);
            assertSameOutcome(label + " getTimestamp", () -> f.getTimestamp(null), c::getTimestamp);
            assertSameOutcome(label + " getIPv4", () -> f.getIPv4(null), c::getIPv4);
            assertSameStrOutcome(label + " getStr", () -> f.getStrA(null), c::getStr);
            assertSameUtf8Outcome(label + " getUtf8", () -> f.getVarcharA(null), c::getUtf8);
        }
    }

    private static void assertSameDoubleOutcome(String label, Supplier<Double> expected, Supplier<Double> actual) {
        Throwable expectedErr = null;
        double expectedVal = 0;
        try {
            expectedVal = expected.get();
        } catch (Throwable t) {
            expectedErr = t;
        }
        Throwable actualErr = null;
        double actualVal = 0;
        try {
            actualVal = actual.get();
        } catch (Throwable t) {
            actualErr = t;
        }
        if (expectedErr != null || actualErr != null) {
            assertSameException(label, expectedErr, actualErr);
            return;
        }
        Assert.assertEquals(label, Double.doubleToRawLongBits(expectedVal), Double.doubleToRawLongBits(actualVal));
    }

    private static void assertSameException(String label, Throwable expected, Throwable actual) {
        if (expected == null) {
            Assert.fail(label + ": expected value, got " + actual);
        }
        if (actual == null) {
            Assert.fail(label + ": expected " + expected + ", got value");
        }
        Assert.assertEquals(label + " exception class", expected.getClass(), actual.getClass());
        if (expected instanceof ImplicitCastException) {
            Assert.assertEquals(label + " exception message", expected.getMessage(), actual.getMessage());
        }
    }

    private static void assertSameFloatOutcome(String label, Supplier<Float> expected, Supplier<Float> actual) {
        Throwable expectedErr = null;
        float expectedVal = 0;
        try {
            expectedVal = expected.get();
        } catch (Throwable t) {
            expectedErr = t;
        }
        Throwable actualErr = null;
        float actualVal = 0;
        try {
            actualVal = actual.get();
        } catch (Throwable t) {
            actualErr = t;
        }
        if (expectedErr != null || actualErr != null) {
            assertSameException(label, expectedErr, actualErr);
            return;
        }
        Assert.assertEquals(label, Float.floatToRawIntBits(expectedVal), Float.floatToRawIntBits(actualVal));
    }

    private static <T> void assertSameOutcome(String label, Supplier<T> expected, Supplier<T> actual) {
        Throwable expectedErr = null;
        T expectedVal = null;
        try {
            expectedVal = expected.get();
        } catch (Throwable t) {
            expectedErr = t;
        }
        Throwable actualErr = null;
        T actualVal = null;
        try {
            actualVal = actual.get();
        } catch (Throwable t) {
            actualErr = t;
        }
        if (expectedErr != null || actualErr != null) {
            assertSameException(label, expectedErr, actualErr);
            return;
        }
        Assert.assertEquals(label, expectedVal, actualVal);
    }

    private static void assertSameStrOutcome(String label, Supplier<CharSequence> expected, Supplier<CharSequence> actual) {
        assertSameOutcome(
                label,
                () -> {
                    final CharSequence s = expected.get();
                    return s == null ? null : s.toString();
                },
                () -> {
                    final CharSequence s = actual.get();
                    return s == null ? null : s.toString();
                }
        );
    }

    private static void assertSameUtf8Outcome(String label, Supplier<Utf8Sequence> expected, Supplier<Utf8Sequence> actual) {
        assertSameOutcome(
                label,
                () -> {
                    final Utf8Sequence s = expected.get();
                    return s == null ? null : s.toString();
                },
                () -> {
                    final Utf8Sequence s = actual.get();
                    return s == null ? null : s.toString();
                }
        );
    }

    private static ObjList<ConstantExpression> buildAllCases() {
        final ObjList<ConstantExpression> cases = new ObjList<>();
        cases.add(new ConstantExpression().ofNull(0));
        cases.add(new ConstantExpression().ofBoolean(false, 0));
        cases.add(new ConstantExpression().ofBoolean(true, 0));
        cases.add(new ConstantExpression().ofByte(Byte.MIN_VALUE, 0));
        cases.add(new ConstantExpression().ofByte((byte) -1, 0));
        cases.add(new ConstantExpression().ofByte((byte) 0, 0));
        cases.add(new ConstantExpression().ofByte((byte) 1, 0));
        cases.add(new ConstantExpression().ofByte(Byte.MAX_VALUE, 0));
        cases.add(new ConstantExpression().ofShort(Short.MIN_VALUE, 0));
        cases.add(new ConstantExpression().ofShort((short) -1, 0));
        cases.add(new ConstantExpression().ofShort((short) 0, 0));
        cases.add(new ConstantExpression().ofShort((short) 65, 0));
        cases.add(new ConstantExpression().ofShort(Short.MAX_VALUE, 0));
        cases.add(new ConstantExpression().ofChar((char) 0, 0));
        cases.add(new ConstantExpression().ofChar('0', 0));
        cases.add(new ConstantExpression().ofChar('5', 0));
        cases.add(new ConstantExpression().ofChar('9', 0));
        cases.add(new ConstantExpression().ofChar('a', 0));
        cases.add(new ConstantExpression().ofChar('é', 0));
        cases.add(new ConstantExpression().ofInt(Numbers.INT_NULL, 0));
        cases.add(new ConstantExpression().ofInt(Numbers.INT_NULL + 1, 0));
        cases.add(new ConstantExpression().ofInt(-1, 0));
        cases.add(new ConstantExpression().ofInt(0, 0));
        cases.add(new ConstantExpression().ofInt(1, 0));
        cases.add(new ConstantExpression().ofInt(Integer.MAX_VALUE, 0));
        cases.add(new ConstantExpression().ofLong(Numbers.LONG_NULL, 0));
        cases.add(new ConstantExpression().ofLong(Numbers.LONG_NULL + 1, 0));
        cases.add(new ConstantExpression().ofLong(-1L, 0));
        cases.add(new ConstantExpression().ofLong(0L, 0));
        cases.add(new ConstantExpression().ofLong(1L, 0));
        cases.add(new ConstantExpression().ofLong(Long.MAX_VALUE, 0));
        cases.add(new ConstantExpression().ofDate(Numbers.LONG_NULL, 0));
        cases.add(new ConstantExpression().ofDate(-86_400_000L, 0));
        cases.add(new ConstantExpression().ofDate(0L, 0));
        cases.add(new ConstantExpression().ofDate(1_700_000_000_000L, 0));
        for (int tsType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            cases.add(new ConstantExpression().ofTimestamp(Numbers.LONG_NULL, tsType, 0));
            cases.add(new ConstantExpression().ofTimestamp(-1_000_000L, tsType, 0));
            cases.add(new ConstantExpression().ofTimestamp(0L, tsType, 0));
            cases.add(new ConstantExpression().ofTimestamp(1_700_000_000_123_456L, tsType, 0));
        }
        cases.add(new ConstantExpression().ofFloat(Float.NaN, 0));
        cases.add(new ConstantExpression().ofFloat(Float.NEGATIVE_INFINITY, 0));
        cases.add(new ConstantExpression().ofFloat(Float.POSITIVE_INFINITY, 0));
        cases.add(new ConstantExpression().ofFloat(-0.0f, 0));
        cases.add(new ConstantExpression().ofFloat(0.0f, 0));
        cases.add(new ConstantExpression().ofFloat(Float.MIN_VALUE, 0));
        cases.add(new ConstantExpression().ofFloat(-1.5f, 0));
        cases.add(new ConstantExpression().ofFloat(Float.MAX_VALUE, 0));
        cases.add(new ConstantExpression().ofDouble(Double.NaN, 0));
        cases.add(new ConstantExpression().ofDouble(Double.NEGATIVE_INFINITY, 0));
        cases.add(new ConstantExpression().ofDouble(Double.POSITIVE_INFINITY, 0));
        cases.add(new ConstantExpression().ofDouble(-0.0, 0));
        cases.add(new ConstantExpression().ofDouble(0.0, 0));
        cases.add(new ConstantExpression().ofDouble(Double.MIN_VALUE, 0));
        cases.add(new ConstantExpression().ofDouble(-1.5, 0));
        cases.add(new ConstantExpression().ofDouble(1.0e100, 0));
        cases.add(new ConstantExpression().ofDouble(Double.MAX_VALUE, 0));
        final String[] texts = {
                null, "", "0", "42", "-128", "3.25", "a", "abc",
                "192.168.1.1", "2024-02-29T12:34:56.789000Z", MULTI_BYTE
        };
        for (String text : texts) {
            cases.add(new ConstantExpression().ofString(text, 0));
            cases.add(new ConstantExpression().ofSymbol(text, 0));
            cases.add(new ConstantExpression().ofVarchar(text == null ? null : new Utf8String(text), 0));
        }
        cases.add(new ConstantExpression().ofIPv4(Numbers.IPv4_NULL, 0));
        cases.add(new ConstantExpression().ofIPv4(1, 0));
        cases.add(new ConstantExpression().ofIPv4(0xC0A80101, 0));
        cases.add(new ConstantExpression().ofUuid(Numbers.LONG_NULL, Numbers.LONG_NULL, 0));
        cases.add(new ConstantExpression().ofUuid(1L, 2L, 0));
        cases.add(new ConstantExpression().ofLong128(Numbers.LONG_NULL, Numbers.LONG_NULL, 0));
        cases.add(new ConstantExpression().ofLong128(1L, 2L, 0));
        cases.add(new ConstantExpression().ofLong256(Long256Impl.NULL_LONG256, 0));
        final Long256Impl l256 = new Long256Impl();
        l256.setAll(12345L, 2L, 3L, 4L);
        cases.add(new ConstantExpression().ofLong256(l256, 0));
        cases.add(new ConstantExpression().ofGeoHash(GeoHashes.BYTE_NULL, ColumnType.getGeoHashTypeWithBits(5), 0));
        cases.add(new ConstantExpression().ofGeoHash(0b10101L, ColumnType.getGeoHashTypeWithBits(5), 0));
        cases.add(new ConstantExpression().ofGeoHash(GeoHashes.SHORT_NULL, ColumnType.getGeoHashTypeWithBits(10), 0));
        cases.add(new ConstantExpression().ofGeoHash(0b1010101010L, ColumnType.getGeoHashTypeWithBits(10), 0));
        cases.add(new ConstantExpression().ofGeoHash(GeoHashes.INT_NULL, ColumnType.getGeoHashTypeWithBits(20), 0));
        cases.add(new ConstantExpression().ofGeoHash(12345L, ColumnType.getGeoHashTypeWithBits(20), 0));
        cases.add(new ConstantExpression().ofGeoHash(GeoHashes.NULL, ColumnType.getGeoHashTypeWithBits(40), 0));
        cases.add(new ConstantExpression().ofGeoHash(123456789L, ColumnType.getGeoHashTypeWithBits(40), 0));
        cases.add(new ConstantExpression().ofDecimal(ColumnType.getDecimalType(2, 1), 0, 0, 0, Decimals.DECIMAL8_NULL, 0));
        cases.add(new ConstantExpression().ofDecimal(ColumnType.getDecimalType(2, 1), 0, 0, 0, 12, 0));
        cases.add(new ConstantExpression().ofDecimal(ColumnType.getDecimalType(4, 2), 0, 0, 0, Decimals.DECIMAL16_NULL, 0));
        cases.add(new ConstantExpression().ofDecimal(ColumnType.getDecimalType(4, 2), 0, 0, 0, 1234, 0));
        cases.add(new ConstantExpression().ofDecimal(ColumnType.getDecimalType(9, 2), 0, 0, 0, Decimals.DECIMAL32_NULL, 0));
        cases.add(new ConstantExpression().ofDecimal(ColumnType.getDecimalType(9, 2), 0, 0, 0, 123456, 0));
        cases.add(new ConstantExpression().ofDecimal(ColumnType.getDecimalType(18, 2), 0, 0, 0, Decimals.DECIMAL64_NULL, 0));
        cases.add(new ConstantExpression().ofDecimal(ColumnType.getDecimalType(18, 2), 0, 0, 0, 123456789L, 0));
        cases.add(new ConstantExpression().ofDecimal(ColumnType.getDecimalType(38, 4), 0, 0, Decimals.DECIMAL128_HI_NULL, Decimals.DECIMAL128_LO_NULL, 0));
        cases.add(new ConstantExpression().ofDecimal(ColumnType.getDecimalType(38, 4), 0, 0, 1L, 2L, 0));
        cases.add(new ConstantExpression().ofDecimal(ColumnType.getDecimalType(76, 4), Decimals.DECIMAL256_HH_NULL, Decimals.DECIMAL256_HL_NULL, Decimals.DECIMAL256_LH_NULL, Decimals.DECIMAL256_LL_NULL, 0));
        cases.add(new ConstantExpression().ofDecimal(ColumnType.getDecimalType(76, 4), 0, 0, 1L, 2L, 0));
        cases.add(new ConstantExpression().ofInterval(Numbers.LONG_NULL, Numbers.LONG_NULL, ColumnType.INTERVAL_TIMESTAMP_MICRO, 0));
        cases.add(new ConstantExpression().ofInterval(0L, 100L, ColumnType.INTERVAL_TIMESTAMP_MICRO, 0));
        cases.add(new ConstantExpression().ofInterval(0L, 100L, ColumnType.INTERVAL_TIMESTAMP_NANO, 0));
        cases.add(new ConstantExpression().ofBinaryNull(0));
        return cases;
    }

    private static String describe(ConstantExpression c) {
        return ColumnType.nameOf(c.getDataType()) + "(long=" + c.getLongValue() + ", null=" + c.isNull() + ")";
    }

    private static void assertEquals(String message, String expected, CharSequence actual) {
        Assert.assertEquals(message, expected, actual == null ? null : actual.toString());
    }

    private static void assertSqlLiteral(String expected, CharSequence text) {
        final StringSink sink = new StringSink();
        ConstantExpression.putSqlLiteral(sink, text);
        Assert.assertEquals(expected, sink.toString());
    }

    private static void assertText(ConstantExpression constant, String text, String chars, String symbolKeyText) {
        final String type = ColumnType.nameOf(constant.getDataType());
        assertEquals(type + " getText()", text, constant.getText());
        assertEquals(type + " getChars()", chars, constant.getChars());
        assertEquals(type + " getSymbolKeyText()", symbolKeyText, constant.getSymbolKeyText());
        if (chars != null) {
            final StringSink sink = new StringSink();
            ConstantExpression.putSqlLiteral(sink, constant.getChars());
            Assert.assertEquals(type + " SQL literal", '\'' + chars.replace("'", "''") + '\'', sink.toString());
        }
    }
}
