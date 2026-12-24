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

package io.questdb.test.cutlass.qwp;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.protocol.QwpParseException;
import io.questdb.cutlass.qwp.protocol.QwpVarint;
import io.questdb.cutlass.qwp.server.egress.QwpEgressRequestDecoder;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.nio.charset.StandardCharsets;

/**
 * Unit tests for {@link QwpEgressRequestDecoder}: build a QUERY_REQUEST (or CANCEL /
 * CREDIT) payload directly in native memory and verify the decoded fields.
 * <p>
 * Every test runs inside {@link TestUtils#assertMemoryLeak} -- the decoder operates on
 * native memory and any allocation that escapes the test must fail the build.
 */
public class QwpEgressRequestDecoderTest {

    @ClassRule
    public static final TemporaryFolder temp = new TemporaryFolder();

    @Test
    public void testCancelBody() throws Exception {
        runWithBuf(32, (buf, _, decoder) -> {
            long p = buf;
            Unsafe.putByte(p++, QwpEgressMsgKind.CANCEL);
            Unsafe.putLong(p, 0xCAFEBABE_DEADBEEFL);
            int totalLen = (int) (p + 8 - buf);
            Assert.assertEquals(0xCAFEBABE_DEADBEEFL, decoder.decodeCancel(buf, totalLen));
        });
    }

    @Test
    public void testCancelRejectsTruncated() throws Exception {
        runWithBuf(32, (buf, _, decoder) -> {
            Unsafe.putByte(buf, QwpEgressMsgKind.CANCEL);
            try {
                decoder.decodeCancel(buf, 8); // need at least 9 bytes
                Assert.fail("expected QwpParseException for short CANCEL");
            } catch (QwpParseException expected) {
                Assert.assertTrue(expected.getFlyweightMessage().toString().contains("CANCEL"));
            }
        });
    }

    @Test
    public void testCreditBody() throws Exception {
        runWithBuf(32, (buf, _, decoder) -> {
            long p = buf;
            Unsafe.putByte(p++, QwpEgressMsgKind.CREDIT);
            Unsafe.putLong(p, 1L);
            p += 8;
            p = QwpVarint.encode(p, 4096L);
            int totalLen = (int) (p - buf);
            Assert.assertEquals(4096L, decoder.decodeCredit(buf, totalLen));
        });
    }

    @Test
    public void testCreditRejectsTruncated() throws Exception {
        runWithBuf(32, (buf, _, decoder) -> {
            try {
                decoder.decodeCredit(buf, 9);
                Assert.fail("expected QwpParseException for short CREDIT");
            } catch (QwpParseException expected) {
                Assert.assertTrue(expected.getFlyweightMessage().toString().contains("CREDIT"));
            }
        });
    }

    /**
     * Bindless queries use the SQL text verbatim as the select-cache key,
     * preserving the existing cache shape for the 99% path.
     */
    @Test
    public void testSelectCacheKeyNoBindsEqualsSql() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int total = writeBindScaffold(buf, 0);
            decoder.decodeQueryRequest(buf, total, bindVars);
            CharSequence key = decoder.buildSelectCacheKey(bindVars);
            Assert.assertSame("bindless key must be the sql sink itself (no composition)",
                    decoder.sql, key);
        });
    }

    @Test
    public void testDecodeBooleanBind() throws Exception {
        runWithBuf(128, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            p = writeNonNullBind(p, QwpConstants.TYPE_BOOLEAN);
            Unsafe.putByte(p++, (byte) 0x01);
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertTrue(bindVars.getFunction(0).getBool(null));
        });
    }

    @Test
    public void testDecodeByteShortCharInt() throws Exception {
        runWithBuf(256, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 4);
            long p = buf + totalLen;
            p = writeNonNullBind(p, QwpConstants.TYPE_BYTE);
            Unsafe.putByte(p++, (byte) 0x7F);
            p = writeNonNullBind(p, QwpConstants.TYPE_SHORT);
            Unsafe.putShort(p, (short) -12_345);
            p += 2;
            p = writeNonNullBind(p, QwpConstants.TYPE_CHAR);
            Unsafe.putShort(p, (short) 'Q');
            p += 2;
            p = writeNonNullBind(p, QwpConstants.TYPE_INT);
            Unsafe.putInt(p, -1_234_567);
            p += 4;
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals((byte) 0x7F, bindVars.getFunction(0).getByte(null));
            Assert.assertEquals((short) -12_345, bindVars.getFunction(1).getShort(null));
            Assert.assertEquals('Q', bindVars.getFunction(2).getChar(null));
            Assert.assertEquals(-1_234_567, bindVars.getFunction(3).getInt(null));
        });
    }

    @Test
    public void testDecodeCancelMsgKindRoutingViaPeek() throws Exception {
        runWithBuf(16, (buf, _, decoder) -> {
            Unsafe.putByte(buf, QwpEgressMsgKind.CANCEL);
            Assert.assertEquals(QwpEgressMsgKind.CANCEL, decoder.peekMsgKind(buf));
        });
    }

    /**
     * Regression for DECIMAL128 NULL bind: the NULL sentinel must be recognised as NULL
     * by Decimals.isNull. Prior to the fix, the decoder wrote LONG_NULL to both the HI
     * and LO halves, producing a value that was not the canonical DECIMAL128 NULL.
     */
    @Test
    public void testDecodeDecimal128NullBind() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            p = writeNullBind(p, QwpConstants.TYPE_DECIMAL128);
            Unsafe.putByte(p++, (byte) 2); // scale
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);

            Function f = bindVars.getFunction(0);
            Decimal128 sink = new Decimal128();
            f.getDecimal128(null, sink);
            Assert.assertTrue("DECIMAL128 NULL sentinel must be recognised as null", sink.isNull());
        });
    }

    @Test
    public void testDecodeDecimal128RoundTrip() throws Exception {
        runWithBuf(128, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            p = writeNonNullBind(p, QwpConstants.TYPE_DECIMAL128);
            Unsafe.putByte(p++, (byte) 6); // scale
            Unsafe.putLong(p, 0x0123456789ABCDEFL); // lo
            p += 8;
            Unsafe.putLong(p, 0x0011223344556677L); // hi
            p += 8;
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);

            Decimal128 sink = new Decimal128();
            bindVars.getFunction(0).getDecimal128(null, sink);
            Assert.assertFalse("non-null DECIMAL128 must not be flagged as null", sink.isNull());
            Assert.assertEquals(0x0011223344556677L, sink.getHigh());
            Assert.assertEquals(0x0123456789ABCDEFL, sink.getLow());
        });
    }

    /**
     * Regression: DECIMAL128 scale byte must be validated against Decimals.MAX_SCALE.
     * Prior to the fix the decoder forwarded the raw byte (0..255) into
     * {@code ColumnType.getDecimalType}, which guards the range with {@code assert} only.
     */
    @Test
    public void testDecodeDecimal128ScaleOutOfRange() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            p = writeNullBind(p, QwpConstants.TYPE_DECIMAL128);
            Unsafe.putByte(p++, (byte) 200); // scale -- outside 0..76
            try {
                decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                Assert.fail("expected QwpParseException for DECIMAL128 scale=200");
            } catch (QwpParseException expected) {
                Assert.assertTrue("error must mention scale: " + expected.getFlyweightMessage(),
                        expected.getFlyweightMessage().toString().contains("scale"));
            }
        });
    }

    /**
     * Regression for DECIMAL256 NULL bind: all four legs passing LONG_NULL produced a
     * different 256-bit value that {@link Decimal256#isNull()} does not recognise.
     */
    @Test
    public void testDecodeDecimal256NullBind() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            p = writeNullBind(p, QwpConstants.TYPE_DECIMAL256);
            Unsafe.putByte(p++, (byte) 10); // scale
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);

            Function f = bindVars.getFunction(0);
            Decimal256 sink = new Decimal256();
            f.getDecimal256(null, sink);
            Assert.assertTrue("DECIMAL256 NULL sentinel must be recognised as null", sink.isNull());
        });
    }

    /**
     * Regression: DECIMAL256 scale byte must be validated against Decimals.MAX_SCALE.
     * See {@link #testDecodeDecimal128ScaleOutOfRange} for the underlying rationale.
     */
    @Test
    public void testDecodeDecimal256ScaleOutOfRange() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            p = writeNullBind(p, QwpConstants.TYPE_DECIMAL256);
            Unsafe.putByte(p++, (byte) 200); // scale -- outside 0..76
            try {
                decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                Assert.fail("expected QwpParseException for DECIMAL256 scale=200");
            } catch (QwpParseException expected) {
                Assert.assertTrue("error must mention scale: " + expected.getFlyweightMessage(),
                        expected.getFlyweightMessage().toString().contains("scale"));
            }
        });
    }

    @Test
    public void testDecodeDecimal64NullBind() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            p = writeNullBind(p, QwpConstants.TYPE_DECIMAL64);
            Unsafe.putByte(p++, (byte) 4); // scale
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);

            Assert.assertEquals(Numbers.LONG_NULL, bindVars.getFunction(0).getDecimal64(null));
        });
    }

    /**
     * Regression: DECIMAL64 scale byte must be validated against Decimals.MAX_SCALE.
     * See {@link #testDecodeDecimal128ScaleOutOfRange} for the underlying rationale.
     */
    @Test
    public void testDecodeDecimal64ScaleOutOfRange() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            p = writeNullBind(p, QwpConstants.TYPE_DECIMAL64);
            Unsafe.putByte(p++, (byte) 200); // scale -- outside 0..76
            try {
                decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                Assert.fail("expected QwpParseException for DECIMAL64 scale=200");
            } catch (QwpParseException expected) {
                Assert.assertTrue("error must mention scale: " + expected.getFlyweightMessage(),
                        expected.getFlyweightMessage().toString().contains("scale"));
            }
        });
    }

    @Test
    public void testDecodeFloatAndDoubleBind() throws Exception {
        runWithBuf(128, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 2);
            long p = buf + totalLen;
            p = writeNonNullBind(p, QwpConstants.TYPE_FLOAT);
            Unsafe.putInt(p, Float.floatToRawIntBits(3.14f));
            p += 4;
            p = writeNonNullBind(p, QwpConstants.TYPE_DOUBLE);
            Unsafe.putLong(p, Double.doubleToRawLongBits(2.718281828));
            p += 8;
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(3.14f, bindVars.getFunction(0).getFloat(null), 0.0f);
            Assert.assertEquals(2.718281828, bindVars.getFunction(1).getDouble(null), 0.0);
        });
    }

    @Test
    public void testDecodeGeohashBindRoundTripAtMaxPrecision() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            p = writeNonNullBind(p, QwpConstants.TYPE_GEOHASH);
            p = QwpVarint.encode(p, ColumnType.GEOLONG_MAX_BITS); // 60 bits => 8 bytes
            Unsafe.putLong(p, 0x0FFF_FFFF_FFFF_FFFFL);
            p += 8;
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(0x0FFF_FFFF_FFFF_FFFFL, bindVars.getFunction(0).getGeoLong(null));
        });
    }

    @Test
    public void testDecodeLong256Bind() throws Exception {
        runWithBuf(128, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            p = writeNonNullBind(p, QwpConstants.TYPE_LONG256);
            Unsafe.putLong(p, 0x11L);
            p += 8;
            Unsafe.putLong(p, 0x22L);
            p += 8;
            Unsafe.putLong(p, 0x33L);
            p += 8;
            Unsafe.putLong(p, 0x44L);
            p += 8;
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            io.questdb.std.Long256 v = bindVars.getFunction(0).getLong256A(null);
            Assert.assertEquals(0x11L, v.getLong0());
            Assert.assertEquals(0x22L, v.getLong1());
            Assert.assertEquals(0x33L, v.getLong2());
            Assert.assertEquals(0x44L, v.getLong3());
        });
    }

    /**
     * Regression for GEOHASH bind: precision_bits of 0 or >60 must be rejected with a
     * QwpParseException, not propagated into ColumnType.getGeoHashTypeWithBits which
     * is assert-only.
     */
    @Test
    public void testDecodeGeohashBindRejectsOutOfRangePrecision() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            p = writeNullBind(p, QwpConstants.TYPE_GEOHASH);
            p = QwpVarint.encode(p, 0); // precision_bits = 0 -- invalid
            try {
                decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                Assert.fail("expected QwpParseException for precision_bits=0");
            } catch (QwpParseException expected) {
                Assert.assertTrue("error must mention precision_bits: " + expected.getFlyweightMessage(),
                        expected.getFlyweightMessage().toString().contains("precision_bits"));
            }
        });
    }

    @Test
    public void testDecodeGeohashBindRejectsPrecisionAboveMax() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            p = writeNullBind(p, QwpConstants.TYPE_GEOHASH);
            p = QwpVarint.encode(p, ColumnType.GEOLONG_MAX_BITS + 1); // 61
            try {
                decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                Assert.fail("expected QwpParseException for precision_bits=61");
            } catch (QwpParseException expected) {
                Assert.assertTrue(expected.getFlyweightMessage().toString().contains("precision_bits"));
            }
        });
    }

    @Test
    public void testDecodeMixedBinds() throws Exception {
        runWithBuf(256, (buf, bindVars, decoder) -> {
            byte[] sql = "SELECT ?, ?, ?".getBytes(StandardCharsets.UTF_8);
            byte[] s = "abc".getBytes(StandardCharsets.UTF_8);

            int len = writeQueryRequest(buf, 100, sql, 0, 3);
            long p = buf + len;

            p = writeNonNullBind(p, QwpConstants.TYPE_LONG);
            Unsafe.putLong(p, 42L);
            p += 8;

            p = writeNonNullBind(p, QwpConstants.TYPE_VARCHAR);
            Unsafe.putInt(p, 0);
            p += 4;
            Unsafe.putInt(p, s.length);
            p += 4;
            for (byte b : s) Unsafe.putByte(p++, b);

            p = writeNullBind(p, QwpConstants.TYPE_LONG);

            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(100L, decoder.requestId);
            Assert.assertEquals(42L, bindVars.getFunction(0).getLong(null));
            Assert.assertEquals("abc", bindVars.getFunction(1).getStrA(null).toString());
            Assert.assertEquals(Numbers.LONG_NULL, bindVars.getFunction(2).getLong(null));
        });
    }

    @Test
    public void testDecodeStringBind() throws Exception {
        runWithBuf(256, (buf, bindVars, decoder) -> {
            byte[] sql = "SELECT ?".getBytes(StandardCharsets.UTF_8);
            byte[] bindStr = "hello".getBytes(StandardCharsets.UTF_8);

            int len = writeQueryRequest(buf, 7, sql, 0, 1);
            long p = buf + len;
            p = writeNonNullBind(p, QwpConstants.TYPE_VARCHAR);
            Unsafe.putInt(p, 0);
            p += 4;
            Unsafe.putInt(p, bindStr.length);
            p += 4;
            for (byte b : bindStr) Unsafe.putByte(p++, b);

            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(7L, decoder.requestId);
            Assert.assertEquals("hello", bindVars.getFunction(0).getStrA(null).toString());
        });
    }

    @Test
    public void testDecodeTimestampAndDateBind() throws Exception {
        runWithBuf(128, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 2);
            long p = buf + totalLen;
            p = writeNonNullBind(p, QwpConstants.TYPE_TIMESTAMP);
            Unsafe.putLong(p, 1_700_000_000_000_000L);
            p += 8;
            p = writeNonNullBind(p, QwpConstants.TYPE_DATE);
            Unsafe.putLong(p, 1_700_000_000_000L);
            p += 8;
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);

            Function ts = bindVars.getFunction(0);
            Assert.assertEquals(1_700_000_000_000_000L, ts.getTimestamp(null));
            Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, ts.getType());
            Assert.assertEquals(1_700_000_000_000L, bindVars.getFunction(1).getDate(null));
        });
    }

    @Test
    public void testDecodeNoBinds() throws Exception {
        runWithBuf(256, (buf, bindVars, decoder) -> {
            byte[] sql = "SELECT 1".getBytes(StandardCharsets.UTF_8);
            int len = writeQueryRequest(buf, 42, sql, 0, 0);
            decoder.decodeQueryRequest(buf, len, bindVars);
            Assert.assertEquals(42L, decoder.requestId);
            Assert.assertEquals(0L, decoder.initialCredit);
            Assert.assertEquals("SELECT 1", decoder.sql.toString());
        });
    }

    @Test
    public void testDecodeNullStringBind() throws Exception {
        runWithBuf(128, (buf, bindVars, decoder) -> {
            byte[] sql = "SELECT ?".getBytes(StandardCharsets.UTF_8);
            int len = writeQueryRequest(buf, 9, sql, 0, 1);
            long p = buf + len;
            p = writeNullBind(p, QwpConstants.TYPE_VARCHAR);
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);

            Function bind0 = bindVars.getFunction(0);
            Assert.assertNotNull(bind0);
            Assert.assertNull("NULL string bind must surface as null", bind0.getStrA(null));
        });
    }

    /**
     * Regression for TIMESTAMP_NANOS bind unit loss: before the fix, the decoder
     * routed TYPE_TIMESTAMP_NANOS through setTimestamp() (same as TYPE_TIMESTAMP),
     * which tagged the bind variable as TIMESTAMP_MICRO. Downstream coercion would
     * then multiply the value by 1000 when the placeholder is TIMESTAMP_NANO. The
     * type tag on the bind is the load-bearing distinction.
     */
    @Test
    public void testDecodeTimestampNanosBindIsTaggedAsNanos() throws Exception {
        runWithBuf(128, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            p = writeNonNullBind(p, QwpConstants.TYPE_TIMESTAMP_NANOS);
            Unsafe.putLong(p, 1_700_000_000_000_000_000L);
            p += 8;
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);

            Function ts = bindVars.getFunction(0);
            Assert.assertEquals("TIMESTAMP_NANOS bind must tag as TIMESTAMP_NANO",
                    ColumnType.TIMESTAMP_NANO, ts.getType());
            Assert.assertEquals(1_700_000_000_000_000_000L, ts.getTimestamp(null));
        });
    }

    @Test
    public void testDecodeUuidBind() throws Exception {
        runWithBuf(128, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            p = writeNonNullBind(p, QwpConstants.TYPE_UUID);
            Unsafe.putLong(p, 0xA0EE_0000_0000_0001L);
            p += 8;
            Unsafe.putLong(p, 0xFFFF_FFFF_FFFF_FFFEL);
            p += 8;
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Function f = bindVars.getFunction(0);
            Assert.assertEquals(0xA0EE_0000_0000_0001L, f.getLong128Lo(null));
            Assert.assertEquals(0xFFFF_FFFF_FFFF_FFFEL, f.getLong128Hi(null));
        });
    }

    @Test
    public void testDecodeVarcharBind() throws Exception {
        runWithBuf(256, (buf, bindVars, decoder) -> {
            byte[] sql = "SELECT ?".getBytes(StandardCharsets.UTF_8);
            byte[] bindStr = "world".getBytes(StandardCharsets.UTF_8);

            int len = writeQueryRequest(buf, 8, sql, 0, 1);
            long p = buf + len;
            p = writeNonNullBind(p, QwpConstants.TYPE_VARCHAR);
            Unsafe.putInt(p, 0);
            p += 4;
            Unsafe.putInt(p, bindStr.length);
            p += 4;
            for (byte b : bindStr) Unsafe.putByte(p++, b);

            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(8L, decoder.requestId);
            io.questdb.std.str.Utf8Sequence got = bindVars.getFunction(0).getVarcharA(null);
            Assert.assertNotNull("non-null VARCHAR bind must not decode as null", got);
            Assert.assertEquals(bindStr.length, got.size());
            for (int i = 0; i < bindStr.length; i++) {
                Assert.assertEquals("byte " + i, bindStr[i], got.byteAt(i));
            }
        });
    }

    @Test
    public void testDecodeTimestampNanosNullBind() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            p = writeNullBind(p, QwpConstants.TYPE_TIMESTAMP_NANOS);
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);

            Function ts = bindVars.getFunction(0);
            Assert.assertEquals(ColumnType.TIMESTAMP_NANO, ts.getType());
            Assert.assertEquals(Numbers.LONG_NULL, ts.getTimestamp(null));
        });
    }

    /**
     * The optional {@code query_flags} trailer is parsed after the bind
     * section. A request that carries a non-empty bind section AND a trailer
     * must decode both correctly -- the trailer is read from where the last
     * bind body left off.
     */
    @Test
    public void testDecodeQueryFlagsAfterBinds() throws Exception {
        runWithBuf(128, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 1);
            long p = buf + len;
            p = writeNonNullBind(p, QwpConstants.TYPE_INT);
            Unsafe.putInt(p, 99);
            p += 4;
            p = QwpVarint.encode(p, QwpEgressMsgKind.QUERY_FLAG_RESET_DICT);
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(99, bindVars.getFunction(0).getInt(null));
            Assert.assertEquals(QwpEgressMsgKind.QUERY_FLAG_RESET_DICT, decoder.queryFlags);
        });
    }

    /**
     * Every bit set, the sign bit included: the timeout, row-window, service
     * account and variables bits make the decoder read {@code timeout_ms},
     * {@code skip_rows}, {@code max_rows}, {@code service_account} and then
     * {@code variables} after the flags.
     */
    @Test
    public void testDecodeQueryFlagsAllBitsWithRowWindowFields() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 0);
            long p = buf + len;
            p = QwpVarint.encode(p, -1L);
            p = QwpVarint.encode(p, 2L);
            p = QwpVarint.encode(p, 3L);
            p = QwpVarint.encode(p, 4L);
            p = writeServiceAccount(p, "sa");
            p = writeVariables(p, "@x := 1");
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(-1L, decoder.queryFlags);
            Assert.assertEquals(2L, decoder.timeoutMs);
            Assert.assertEquals(3L, decoder.skipRows);
            Assert.assertEquals(4L, decoder.maxRows);
            TestUtils.assertEquals("sa", decoder.serviceAccount);
            TestUtils.assertEquals("@x := 1", decoder.variables);
        });
    }

    /**
     * Unlike {@code initial_credit} and {@code sql_len}, {@code query_flags} is
     * NOT range-validated: it is consumed purely as a bitmask, so even a value
     * with the sign bit set decodes without error and the RESET_DICT bit is
     * still detectable. Pins the deliberate asymmetry with
     * {@link #testRejectsNegativeInitialCredit}.
     * <p>
     * The value sets every bit but the two row-window bits: those make the
     * request carry {@code skip_rows} and {@code max_rows}, which
     * {@link #testDecodeQueryFlagsAllBitsWithRowWindowFields} covers.
     */
    @Test
    public void testDecodeQueryFlagsHighBitsAccepted() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 0);
            long p = buf + len;
            // 10-byte LEB128 with the sign bit set; bit 0 (RESET_DICT) is set too.
            final long flags = ~(long) (QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS | QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS);
            p = QwpVarint.encode(p, flags);
            Assert.assertEquals("the flags must take all 10 varint bytes", buf + len + 10, p);
            // Every bit includes QUERY_FLAG_TIMEOUT, QUERY_FLAG_SERVICE_ACCOUNT and
            // QUERY_FLAG_VARIABLES, whose timeout_ms, service_account and variables
            // fields follow.
            p = QwpVarint.encode(p, 1_000L);
            p = writeServiceAccount(p, "");
            p = writeVariables(p, "");
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(flags, decoder.queryFlags);
            Assert.assertTrue("sign-bit-set query_flags must decode, not be rejected",
                    decoder.queryFlags < 0);
            Assert.assertTrue("RESET_DICT bit must survive in a sign-bit-set value",
                    (decoder.queryFlags & QwpEgressMsgKind.QUERY_FLAG_RESET_DICT) != 0);
            Assert.assertEquals(1_000L, decoder.timeoutMs);
            Assert.assertEquals(0L, decoder.skipRows);
            Assert.assertEquals(Long.MAX_VALUE, decoder.maxRows);
        });
    }

    /**
     * A malformed {@code query_flags} trailer (a lone continuation byte) must
     * surface as a clean {@link QwpParseException}, not read past the frame.
     */
    @Test
    public void testDecodeQueryFlagsMalformedTrailerThrows() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 0);
            long p = buf + len;
            Unsafe.putByte(p++, (byte) 0x80);
            try {
                decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                Assert.fail("malformed query_flags trailer must throw");
            } catch (QwpParseException expected) {
            }
        });
    }

    /**
     * A multi-byte varint trailer (value &gt; 127) must be consumed in full so
     * the decoded flags carry every bit. Guards against reading only the first
     * continuation byte. The value leaves the timeout and row-window bits
     * clear, so no field follows the flags.
     */
    @Test
    public void testDecodeQueryFlagsMultiByteVarint() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 0);
            long p = buf + len;
            p = QwpVarint.encode(p, 0x18DL); // > 127 => 2-byte varint
            Assert.assertEquals(buf + len + 2, p);
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(0x18DL, decoder.queryFlags);
        });
    }

    /**
     * Happy path: a trailer carrying {@link QwpEgressMsgKind#QUERY_FLAG_RESET_DICT}
     * surfaces on {@link QwpEgressRequestDecoder#queryFlags} with the reset bit set.
     */
    @Test
    public void testDecodeQueryFlagsResetDictBit() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 0);
            long p = buf + len;
            p = QwpVarint.encode(p, QwpEgressMsgKind.QUERY_FLAG_RESET_DICT);
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(QwpEgressMsgKind.QUERY_FLAG_RESET_DICT, decoder.queryFlags);
            Assert.assertTrue("RESET_DICT bit must be set",
                    (decoder.queryFlags & QwpEgressMsgKind.QUERY_FLAG_RESET_DICT) != 0);
        });
    }

    /**
     * A trailer that sets only other bits must leave the RESET_DICT bit clear --
     * the server tests that exact bit, so an adjacent bit must not accidentally
     * trigger a reset.
     */
    @Test
    public void testDecodeQueryFlagsResetDictBitClearWhenOtherBitsSet() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 0);
            long p = buf + len;
            p = QwpVarint.encode(p, QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION); // a bit without a field, NOT RESET_DICT
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(0x04L, decoder.queryFlags);
            Assert.assertEquals("RESET_DICT must read clear when only other bits are set",
                    0, decoder.queryFlags & QwpEgressMsgKind.QUERY_FLAG_RESET_DICT);
        });
    }

    /**
     * Forward compatibility: unknown high bits in {@code query_flags} are
     * preserved verbatim. A newer client can co-set the RESET_DICT bit with a
     * future bit and the server still detects RESET_DICT.
     */
    @Test
    public void testDecodeQueryFlagsUnknownBitsPreserved() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 0);
            long p = buf + len;
            // bit0 (RESET_DICT) + bit11 (unknown) = 0x801
            p = QwpVarint.encode(p, 0x801L);
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(0x801L, decoder.queryFlags);
            Assert.assertTrue("RESET_DICT bit must be detectable alongside unknown bits",
                    (decoder.queryFlags & QwpEgressMsgKind.QUERY_FLAG_RESET_DICT) != 0);
        });
    }

    /**
     * Backward compatibility: a baseline client that predates the trailer leaves
     * {@code p == limit} after the bind section. The decoder must default
     * {@code queryFlags} to 0 rather than reading past the frame.
     */
    @Test
    public void testDecodeQueryFlagsZeroWhenAbsent() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            byte[] sql = "SELECT 1".getBytes(StandardCharsets.UTF_8);
            int len = writeQueryRequest(buf, 1L, sql, 0L, 0);
            decoder.decodeQueryRequest(buf, len, bindVars);
            Assert.assertEquals("no trailer => flags default to 0", 0L, decoder.queryFlags);
        });
    }

    /**
     * An explicit zero trailer decodes to 0, indistinguishable in effect from
     * an absent trailer.
     */
    @Test
    public void testDecodeQueryFlagsZeroWhenExplicitlyZero() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 0);
            long p = buf + len;
            p = QwpVarint.encode(p, 0L);
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(0L, decoder.queryFlags);
        });
    }

    /**
     * {@link QwpEgressMsgKind#QUERY_FLAG_TIMEOUT} announces a {@code timeout_ms}
     * varint right after {@code query_flags}; the decoder exposes it on
     * {@link QwpEgressRequestDecoder#timeoutMs}. A request without the flag
     * carries no timeout.
     */
    @Test
    public void testDecodeQueryTimeout() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 0);
            long p = buf + len;
            p = QwpVarint.encode(p, QwpEgressMsgKind.QUERY_FLAG_TIMEOUT);
            p = QwpVarint.encode(p, 30_000L);
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(QwpEgressMsgKind.QUERY_FLAG_TIMEOUT, decoder.queryFlags);
            Assert.assertEquals(30_000L, decoder.timeoutMs);

            int baselineLen = writeBindScaffold(buf, 0);
            decoder.decodeQueryRequest(buf, baselineLen, bindVars);
            Assert.assertEquals("no trailer => no timeout", 0L, decoder.timeoutMs);
        });
    }

    /**
     * The timeout composes with the other query flags, after binds: flag-gated
     * fields follow the flags whatever else the flags carry.
     */
    @Test
    public void testDecodeQueryTimeoutWithResetDictFlagAfterBinds() throws Exception {
        runWithBuf(128, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 1);
            long p = buf + len;
            p = writeNonNullBind(p, QwpConstants.TYPE_INT);
            Unsafe.putInt(p, 99);
            p += 4;
            p = QwpVarint.encode(p, QwpEgressMsgKind.QUERY_FLAG_RESET_DICT | QwpEgressMsgKind.QUERY_FLAG_TIMEOUT);
            p = QwpVarint.encode(p, 1L);
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(99, bindVars.getFunction(0).getInt(null));
            Assert.assertEquals(QwpEgressMsgKind.QUERY_FLAG_RESET_DICT | QwpEgressMsgKind.QUERY_FLAG_TIMEOUT,
                    decoder.queryFlags);
            Assert.assertEquals(1L, decoder.timeoutMs);
        });
    }

    /**
     * The decoder is pooled and reused across queries on a connection. A query
     * that sets {@code query_flags} must not bleed the flag into a subsequent
     * baseline query that carries no trailer -- {@code queryFlags} is reset at
     * the start of trailer parsing on every decode.
     */
    @Test
    public void testQueryFlagsResetBetweenDecodes() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            // First request carries the reset flag.
            int len = writeBindScaffold(buf, 0);
            long p = buf + len;
            p = QwpVarint.encode(p, QwpEgressMsgKind.QUERY_FLAG_RESET_DICT);
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(QwpEgressMsgKind.QUERY_FLAG_RESET_DICT, decoder.queryFlags);

            // Second request is a baseline frame with no trailer.
            int len2 = writeBindScaffold(buf, 0);
            decoder.decodeQueryRequest(buf, len2, bindVars);
            Assert.assertEquals("flags must not bleed across pooled decodes", 0L, decoder.queryFlags);
        });
    }

    /**
     * A timeout must not bleed into the next request on the pooled decoder, not
     * even when that request fails to decode.
     */
    @Test
    public void testQueryTimeoutResetBetweenDecodes() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 0);
            long p = buf + len;
            p = QwpVarint.encode(p, QwpEgressMsgKind.QUERY_FLAG_TIMEOUT);
            p = QwpVarint.encode(p, 5_000L);
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(5_000L, decoder.timeoutMs);

            // A request whose sql_len overruns the frame.
            int len2 = writeQueryRequest(buf, 2L, "SELECT 1".getBytes(StandardCharsets.UTF_8), 0L, 0);
            try {
                decoder.decodeQueryRequest(buf, len2 - 3, bindVars);
                Assert.fail("a truncated request must not decode");
            } catch (QwpParseException expected) {
            }
            Assert.assertEquals("timeout must not bleed across pooled decodes", 0L, decoder.timeoutMs);
        });
    }

    /**
     * {@link QwpEgressRequestDecoder#reset()} clears the staged flags and the
     * row window so a recycled decoder starts clean.
     */
    @Test
    public void testResetClearsQueryFlags() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 0);
            long p = buf + len;
            p = QwpVarint.encode(p, QwpEgressMsgKind.QUERY_FLAG_RESET_DICT
                    | QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS | QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS);
            p = QwpVarint.encode(p, 5L);
            p = QwpVarint.encode(p, 6L);
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(5L, decoder.skipRows);
            Assert.assertEquals(6L, decoder.maxRows);
            decoder.reset();
            Assert.assertEquals(0L, decoder.queryFlags);
            Assert.assertEquals(0L, decoder.skipRows);
            Assert.assertEquals(Long.MAX_VALUE, decoder.maxRows);
        });
    }

    @Test
    public void testResetClearsQueryTimeout() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 0);
            long p = buf + len;
            p = QwpVarint.encode(p, QwpEgressMsgKind.QUERY_FLAG_TIMEOUT);
            p = QwpVarint.encode(p, 250L);
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(250L, decoder.timeoutMs);
            decoder.reset();
            Assert.assertEquals(0L, decoder.timeoutMs);
        });
    }

    /**
     * The timeout flag without its field is a malformed request.
     */
    @Test
    public void testRejectsMissingQueryTimeout() throws Exception {
        assertRejectsQueryTimeout("timeout_ms missing", p -> p);
    }

    /**
     * A timeout varint with the sign bit set decodes negative; no client means
     * that, so the decoder rejects it like a negative initial_credit.
     */
    @Test
    public void testRejectsNegativeQueryTimeout() throws Exception {
        assertRejectsQueryTimeout("timeout_ms must be positive", p -> {
            for (int i = 0; i < 9; i++) {
                Unsafe.putByte(p++, (byte) 0xFF);
            }
            Unsafe.putByte(p++, (byte) 0x01);
            return p;
        });
    }

    /**
     * A lone continuation byte where the timeout varint should be must surface as
     * a clean {@link QwpParseException}, not read past the frame.
     */
    @Test
    public void testRejectsTruncatedQueryTimeout() throws Exception {
        assertRejectsQueryTimeout(null, p -> {
            Unsafe.putByte(p++, (byte) 0x80);
            return p;
        });
    }

    /**
     * A zero timeout would fail the query before it starts; the decoder rejects it.
     */
    @Test
    public void testRejectsZeroQueryTimeout() throws Exception {
        assertRejectsQueryTimeout("timeout_ms must be positive", p -> QwpVarint.encode(p, 0L));
    }

    @Test
    public void testRejectsArrayBind() throws Exception {
        runWithBuf(128, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            Unsafe.putByte(p++, QwpConstants.TYPE_DOUBLE_ARRAY);
            Unsafe.putByte(p++, (byte) 0); // null_flag = 0
            try {
                decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                Assert.fail("expected QwpParseException rejecting ARRAY bind");
            } catch (QwpParseException expected) {
                Assert.assertTrue(expected.getFlyweightMessage().toString().contains("ARRAY"));
            }
        });
    }

    @Test
    public void testRejectsMalformedSqlUtf8() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            byte[] malformedSql = {'S', 'E', 'L', 'E', 'C', 'T', ' ', '1', (byte) 0xC3};
            int len = writeQueryRequest(buf, 1L, malformedSql, 0L, 0);
            try {
                decoder.decodeQueryRequest(buf, len, bindVars);
                Assert.fail("malformed SQL UTF-8 accepted as [" + decoder.sql + "]");
            } catch (QwpParseException expected) {
                Assert.assertTrue(expected.getFlyweightMessage().toString().contains("SQL"));
            }

            len = writeBindScaffold(buf, 0);
            decoder.decodeQueryRequest(buf, len, bindVars);
            Assert.assertEquals("SELECT 1", decoder.sql.toString());
        });
    }

    @Test
    public void testRejectsMalformedSymbolUtf8() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 1);
            long p = buf + len;
            p = writeNonNullBind(p, QwpConstants.TYPE_SYMBOL);
            Unsafe.putInt(p, 0);
            p += 4;
            Unsafe.putInt(p, 4);
            p += 4;
            Unsafe.putByte(p++, (byte) 'a');
            Unsafe.putByte(p++, (byte) 'b');
            Unsafe.putByte(p++, (byte) 'c');
            Unsafe.putByte(p++, (byte) 0xC3);
            try {
                decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                Assert.fail("malformed SYMBOL UTF-8 accepted as [" + bindVars.getFunction(0).getStrA(null) + "]");
            } catch (QwpParseException expected) {
                Assert.assertTrue(expected.getFlyweightMessage().toString().contains("SYMBOL"));
            }

            len = writeBindScaffold(buf, 1);
            p = buf + len;
            p = writeNonNullBind(p, QwpConstants.TYPE_SYMBOL);
            Unsafe.putInt(p, 0);
            p += 4;
            Unsafe.putInt(p, 2);
            p += 4;
            Unsafe.putByte(p++, (byte) 'o');
            Unsafe.putByte(p++, (byte) 'k');
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals("ok", bindVars.getFunction(0).getStrA(null).toString());
        });
    }

    /**
     * Regression: initial_credit must be rejected if negative. A varint with the sign
     * bit set would otherwise propagate to flow-control accounting.
     */
    @Test
    public void testRejectsNegativeInitialCredit() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            byte[] sql = "OK".getBytes(StandardCharsets.UTF_8);
            long p = buf;
            Unsafe.putByte(p++, QwpEgressMsgKind.QUERY_REQUEST);
            Unsafe.putLong(p, 1L);
            p += 8;
            p = QwpVarint.encode(p, sql.length);
            for (byte b : sql) Unsafe.putByte(p++, b);
            for (int i = 0; i < 9; i++) Unsafe.putByte(p++, (byte) 0xFF);
            Unsafe.putByte(p++, (byte) 0x01);
            try {
                decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                Assert.fail("expected QwpParseException for negative initial_credit");
            } catch (QwpParseException expected) {
                Assert.assertTrue(expected.getFlyweightMessage().toString().contains("initial_credit"));
            }
        });
    }

    /**
     * Regression: a varint sql_len whose sign bit is set must be rejected, not allowed
     * past the bounds check via long-arithmetic wrap.
     */
    @Test
    public void testRejectsNegativeSqlLen() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            long p = buf;
            Unsafe.putByte(p++, QwpEgressMsgKind.QUERY_REQUEST);
            Unsafe.putLong(p, 1L);
            p += 8;
            for (int i = 0; i < 9; i++) Unsafe.putByte(p++, (byte) 0xFF);
            Unsafe.putByte(p++, (byte) 0x01);
            try {
                decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                Assert.fail("expected QwpParseException for negative sql_len");
            } catch (QwpParseException expected) {
                Assert.assertTrue(expected.getFlyweightMessage().toString().contains("sql_len"));
            }
        });
    }

    @Test
    public void testRejectsOversizedSqlLen() throws Exception {
        runWithBuf(32, (buf, bindVars, decoder) -> {
            long p = buf;
            Unsafe.putByte(p++, QwpEgressMsgKind.QUERY_REQUEST);
            Unsafe.putLong(p, 1L);
            p += 8;
            p = QwpVarint.encode(p, 1024); // way past buffer remainder
            try {
                decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                Assert.fail("expected QwpParseException for oversized sql_len");
            } catch (QwpParseException expected) {
                Assert.assertTrue(expected.getFlyweightMessage().toString().contains("sql_len"));
            }
        });
    }

    @Test
    public void testRejectsTruncatedBindBody() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            Unsafe.putByte(p++, QwpConstants.TYPE_LONG);
            Unsafe.putByte(p++, (byte) 0); // null_flag = 0 (non-null)
            // Missing the 8-byte long body.
            try {
                decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                Assert.fail("expected QwpParseException for truncated LONG bind");
            } catch (QwpParseException expected) {
                Assert.assertTrue(expected.getFlyweightMessage().toString().contains("LONG"));
            }
        });
    }

    @Test
    public void testRejectsUnknownBindType() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            Unsafe.putByte(p++, (byte) 0x7F); // unassigned type code
            Unsafe.putByte(p++, (byte) 0);
            try {
                decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                Assert.fail("expected QwpParseException for unknown bind type");
            } catch (QwpParseException expected) {
                Assert.assertTrue(expected.getFlyweightMessage().toString().contains("unsupported wire type"));
            }
        });
    }

    /**
     * The row-window fields follow the flags, which follow the bind section:
     * the decoder reads them from where the last bind body ends.
     */
    @Test
    public void testRowWindowAfterBinds() throws Exception {
        runWithBuf(128, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 2);
            long p = buf + len;
            p = writeNonNullBind(p, QwpConstants.TYPE_LONG);
            Unsafe.putLong(p, 100L);
            p += 8;
            p = writeNullBind(p, QwpConstants.TYPE_LONG);
            p = QwpVarint.encode(p, QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS | QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS);
            p = QwpVarint.encode(p, 1_000L);
            p = QwpVarint.encode(p, 50L);
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(100L, bindVars.getFunction(0).getLong(null));
            Assert.assertEquals(Numbers.LONG_NULL, bindVars.getFunction(1).getLong(null));
            Assert.assertEquals(1_000L, decoder.skipRows);
            Assert.assertEquals(50L, decoder.maxRows);
        });
    }

    /**
     * {@code max_rows} alone follows the flags directly; zero is a valid limit
     * (schema only), distinct from the absent flag, which leaves the stream
     * unbounded.
     */
    @Test
    public void testRowWindowMaxRowsOnly() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            for (long maxRows : new long[]{0L, 1L, 127L, 128L, 1_000_000L, Long.MAX_VALUE - 1, Long.MAX_VALUE}) {
                int len = writeBindScaffold(buf, 0);
                long p = buf + len;
                p = QwpVarint.encode(p, QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS);
                p = QwpVarint.encode(p, maxRows);
                decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                Assert.assertEquals(QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS, decoder.queryFlags);
                Assert.assertEquals(0L, decoder.skipRows);
                Assert.assertEquals(maxRows, decoder.maxRows);
            }
        });
    }

    /**
     * A {@code max_rows} varint of 2^63 or more decodes negative and is
     * rejected rather than read as an empty or unbounded window. 2^63 - 1 is
     * the largest accepted value, see {@link #testRowWindowMaxRowsOnly}.
     */
    @Test
    public void testRowWindowRejectsNegativeMaxRows() throws Exception {
        assertRowWindowRejected(QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS, Long.MIN_VALUE,
                "QUERY_REQUEST: max_rows exceeds 9223372036854775807");
        assertRowWindowRejected(QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS, -1L,
                "QUERY_REQUEST: max_rows exceeds 9223372036854775807");
    }

    @Test
    public void testRowWindowRejectsNegativeSkipRows() throws Exception {
        assertRowWindowRejected(QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS, Long.MIN_VALUE,
                "QUERY_REQUEST: skip_rows exceeds 9223372036854775807");
        assertRowWindowRejected(QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS, -1L,
                "QUERY_REQUEST: skip_rows exceeds 9223372036854775807");
    }

    /**
     * A flag whose field is missing or cut short is a protocol error: the
     * decoder must not read past the frame, nor take the window as absent.
     */
    @Test
    public void testRowWindowRejectsTruncatedFields() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            final int skipAndMax = QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS | QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS;
            // flags, then: nothing; a lone continuation byte; a complete skip_rows
            // and no max_rows; a complete skip_rows and a cut max_rows
            final long[][] fields = {{}, {-128}, {7}, {7, -128}};
            for (long[] trailer : fields) {
                for (int flags : new int[]{QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS, QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS, skipAndMax}) {
                    int len = writeBindScaffold(buf, 0);
                    long p = buf + len;
                    p = QwpVarint.encode(p, flags);
                    for (long b : trailer) {
                        if (b == -128) {
                            Unsafe.putByte(p++, (byte) 0x80);
                        } else {
                            p = QwpVarint.encode(p, b);
                        }
                    }
                    // One flag needs one complete field, and the bytes after it are
                    // ignored; both flags need two.
                    final boolean isComplete = flags != skipAndMax && trailer.length > 0 && trailer[0] == 7;
                    try {
                        decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                        Assert.assertTrue("truncated row window must throw [flags=" + flags
                                + ", fields=" + java.util.Arrays.toString(trailer) + ']', isComplete);
                        Assert.assertEquals(7L, flags == QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS ? decoder.skipRows : decoder.maxRows);
                    } catch (QwpParseException e) {
                        Assert.assertFalse("complete row window must decode [flags=" + flags
                                + ", fields=" + java.util.Arrays.toString(trailer) + ']', isComplete);
                        TestUtils.assertEquals("incomplete varint: buffer underflow", e.getFlyweightMessage());
                    }
                }
            }
        });
    }

    /**
     * The decoder is pooled: a windowed request must not leave its window to
     * the next request on the connection, which may carry no flags at all, or
     * flags without the window bits.
     */
    @Test
    public void testRowWindowResetBetweenDecodes() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 0);
            long p = buf + len;
            p = QwpVarint.encode(p, QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS | QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS);
            p = QwpVarint.encode(p, 9L);
            p = QwpVarint.encode(p, 10L);
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(9L, decoder.skipRows);
            Assert.assertEquals(10L, decoder.maxRows);

            int len2 = writeBindScaffold(buf, 0);
            decoder.decodeQueryRequest(buf, len2, bindVars);
            Assert.assertEquals("skip_rows must not bleed across pooled decodes", 0L, decoder.skipRows);
            Assert.assertEquals("max_rows must not bleed across pooled decodes", Long.MAX_VALUE, decoder.maxRows);

            int len3 = writeBindScaffold(buf, 0);
            p = buf + len3;
            p = QwpVarint.encode(p, QwpEgressMsgKind.QUERY_FLAG_STATS);
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(0L, decoder.skipRows);
            Assert.assertEquals(Long.MAX_VALUE, decoder.maxRows);
        });
    }

    /**
     * Both row-window fields follow the flags in ascending bit order:
     * {@code skip_rows} before {@code max_rows}. Bytes after them are ignored,
     * as bytes after the flags of a baseline request are.
     */
    @Test
    public void testRowWindowSkipAndMaxRows() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 0);
            long p = buf + len;
            p = QwpVarint.encode(p, QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS | QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS
                    | QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS);
            p = QwpVarint.encode(p, 300L);
            p = QwpVarint.encode(p, 20L);
            Unsafe.putByte(p++, (byte) 0x7F); // trailing byte of a future field
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(300L, decoder.skipRows);
            Assert.assertEquals(20L, decoder.maxRows);
        });
    }

    /**
     * {@code skip_rows} alone follows the flags directly, and leaves the stream
     * unbounded.
     */
    @Test
    public void testRowWindowSkipRowsOnly() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            for (long skipRows : new long[]{0L, 1L, 127L, 128L, Long.MAX_VALUE}) {
                int len = writeBindScaffold(buf, 0);
                long p = buf + len;
                p = QwpVarint.encode(p, QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS);
                p = QwpVarint.encode(p, skipRows);
                decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                Assert.assertEquals(skipRows, decoder.skipRows);
                Assert.assertEquals(Long.MAX_VALUE, decoder.maxRows);
            }
        });
    }

    /**
     * Same SQL with a different bind type must produce a different composite key,
     * so a factory compiled for {@code WHERE x = $1::INT} is never reused for
     * {@code WHERE x = $1::VARCHAR}.
     */
    @Test
    public void testSelectCacheKeyDiffersByBindType() throws Exception {
        runWithBuf(128, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            long saved = p;
            p = writeNonNullBind(p, QwpConstants.TYPE_INT);
            Unsafe.putInt(p, 7);
            decoder.decodeQueryRequest(buf, (int) (p + 4 - buf), bindVars);
            String keyInt = decoder.buildSelectCacheKey(bindVars).toString();

            // Rewrite the bind section as TYPE_LONG at the same offset.
            p = writeNonNullBind(saved, QwpConstants.TYPE_LONG);
            Unsafe.putLong(p, 7L);
            decoder.decodeQueryRequest(buf, (int) (p + 8 - buf), bindVars);
            String keyLong = decoder.buildSelectCacheKey(bindVars).toString();

            Assert.assertNotEquals("INT and LONG bind signatures must produce distinct cache keys",
                    keyInt, keyLong);
        });
    }

    /**
     * Same SQL with the same bind type must produce the same composite key, so
     * repeated {@code WHERE x = $1} queries with different INT values hit the
     * select cache instead of recompiling each time.
     */
    @Test
    public void testSelectCacheKeyStableAcrossSameTypeBinds() throws Exception {
        runWithBuf(128, (buf, bindVars, decoder) -> {
            int totalLen = writeBindScaffold(buf, 1);
            long p = buf + totalLen;
            p = writeNonNullBind(p, QwpConstants.TYPE_INT);
            Unsafe.putInt(p, 1);
            decoder.decodeQueryRequest(buf, (int) (p + 4 - buf), bindVars);
            String key1 = decoder.buildSelectCacheKey(bindVars).toString();

            // Decode the same request shape again with a different bind VALUE
            // but the same TYPE. decodeQueryRequest clears bindVars internally.
            Unsafe.putInt(p, 42);
            decoder.decodeQueryRequest(buf, (int) (p + 4 - buf), bindVars);
            String key2 = decoder.buildSelectCacheKey(bindVars).toString();

            Assert.assertEquals("same SQL + same bind type must produce the same cache key",
                    key1, key2);
            Assert.assertTrue("composite key must carry a type prefix [...] on bound queries: " + key1,
                    key1.startsWith("["));
        });
    }

    /**
     * {@code service_account} follows the fields of every lower flag bit, after
     * the bind section: an ASCII name, an empty one for the principal, one with
     * 2-, 3- and 4-byte UTF-8 characters, and one of 300 bytes, whose length
     * takes a 2-byte varint. Bytes after it are ignored.
     */
    @Test
    public void testServiceAccountAfterOtherFields() throws Exception {
        final String[] names = {"sa", "", "s\u00e9rvice_\u20ac_\uD834\uDD1E", "n".repeat(300)};
        runWithBuf(512, (buf, bindVars, decoder) -> {
            for (String name : names) {
                for (int withOtherFields = 0; withOtherFields < 2; withOtherFields++) {
                    int len = writeBindScaffold(buf, 1);
                    long p = writeNonNullBind(buf + len, QwpConstants.TYPE_LONG);
                    Unsafe.putLong(p, 42L);
                    p += 8;
                    final long otherFlags = withOtherFields == 1
                            ? QwpEgressMsgKind.QUERY_FLAG_TIMEOUT | QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS | QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS
                            : 0;
                    p = QwpVarint.encode(p, otherFlags | QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT);
                    if (withOtherFields == 1) {
                        p = QwpVarint.encode(p, 1_500L);
                        p = QwpVarint.encode(p, 3L);
                        p = QwpVarint.encode(p, 4L);
                    }
                    p = writeServiceAccount(p, name);
                    Unsafe.putByte(p++, (byte) 0x7F); // trailing byte of a future field
                    decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                    Assert.assertEquals(42L, bindVars.getFunction(0).getLong(null));
                    TestUtils.assertEquals(name, decoder.serviceAccount);
                    Assert.assertEquals(withOtherFields == 1 ? 1_500L : 0L, decoder.timeoutMs);
                    Assert.assertEquals(withOtherFields == 1 ? 3L : 0L, decoder.skipRows);
                    Assert.assertEquals(withOtherFields == 1 ? 4L : Long.MAX_VALUE, decoder.maxRows);
                }
            }
        });
    }

    /**
     * A request without the flag names no account, whatever bytes follow the
     * flags, and a pooled decoder does not hand the previous request's account
     * to the next one, nor keep it past {@link QwpEgressRequestDecoder#reset()}.
     */
    @Test
    public void testServiceAccountResetBetweenDecodes() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 0);
            long p = QwpVarint.encode(buf + len, QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT);
            p = writeServiceAccount(p, "sa");
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            TestUtils.assertEquals("sa", decoder.serviceAccount);

            // flags without the bit, followed by what would be a service_account
            len = writeBindScaffold(buf, 0);
            p = QwpVarint.encode(buf + len, QwpEgressMsgKind.QUERY_FLAG_STATS);
            p = writeServiceAccount(p, "sa");
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(0, decoder.serviceAccount.length());

            len = writeBindScaffold(buf, 0);
            p = QwpVarint.encode(buf + len, QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT);
            p = writeServiceAccount(p, "sa");
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            TestUtils.assertEquals("sa", decoder.serviceAccount);
            // no flags at all
            decoder.decodeQueryRequest(buf, writeBindScaffold(buf, 0), bindVars);
            Assert.assertEquals(0, decoder.serviceAccount.length());

            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            decoder.reset();
            Assert.assertEquals(0, decoder.serviceAccount.length());
        });
    }

    /**
     * A {@code service_account} the request does not carry whole is a protocol
     * error, and so is one that is not UTF-8: the decoder must not read past the
     * frame, nor take the field as an empty name, which would run the query as
     * the principal.
     */
    @Test
    public void testServiceAccountRejectsMalformedField() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            // {field bytes after the flags, expected message}
            final Object[][] cases = {
                    {new byte[]{}, "QUERY_REQUEST: service_account missing"},
                    // a lone continuation byte of the length
                    {new byte[]{(byte) 0x80}, "incomplete varint: buffer underflow"},
                    // 3 bytes declared, 2 sent
                    {new byte[]{3, 's', 'a'}, "QUERY_REQUEST: service_account length out of range: 3"},
                    // a length of 2^64 - 1, which decodes negative
                    {new byte[]{-1, -1, -1, -1, -1, -1, -1, -1, -1, 1}, "QUERY_REQUEST: service_account length out of range: -1"},
                    // a lone continuation byte of the name, and an overlong encoding of '/'
                    {new byte[]{2, 's', (byte) 0x80}, "QUERY_REQUEST: service_account contains invalid UTF-8"},
                    {new byte[]{2, (byte) 0xC0, (byte) 0xAF}, "QUERY_REQUEST: service_account contains invalid UTF-8"},
            };
            for (Object[] c : cases) {
                int len = writeBindScaffold(buf, 0);
                long p = QwpVarint.encode(buf + len, QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT);
                for (byte b : (byte[]) c[0]) {
                    Unsafe.putByte(p++, b);
                }
                try {
                    decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                    Assert.fail("a malformed service_account must not decode: " + c[1]);
                } catch (QwpParseException e) {
                    TestUtils.assertEquals((String) c[1], e.getFlyweightMessage());
                }
            }
        });
    }

    /**
     * The {@code variables} field follows the fields of the lower flag bits:
     * alone, after the timeout and row window, and after the service account.
     * Text with 2-, 3- and 4-byte UTF-8 characters, empty text, and one of 300
     * bytes, whose length takes a 2-byte varint. Bytes after it are ignored.
     */
    @Test
    public void testVariablesAfterOtherFields() throws Exception {
        final String[] texts = {"@lo := 10, @hi := @lo + 1", "", "@s := 's\u00e9rvice_\u20ac_\uD834\uDD1E'", "@n := '" + "n".repeat(292) + "'"};
        runWithBuf(1024, (buf, bindVars, decoder) -> {
            for (String text : texts) {
                for (int otherFields = 0; otherFields < 3; otherFields++) {
                    int len = writeBindScaffold(buf, 1);
                    long p = writeNonNullBind(buf + len, QwpConstants.TYPE_LONG);
                    Unsafe.putLong(p, 42L);
                    p += 8;
                    long flags = QwpEgressMsgKind.QUERY_FLAG_VARIABLES;
                    if (otherFields > 0) {
                        flags |= QwpEgressMsgKind.QUERY_FLAG_TIMEOUT | QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS | QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS;
                    }
                    if (otherFields > 1) {
                        flags |= QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT;
                    }
                    p = QwpVarint.encode(p, flags);
                    if (otherFields > 0) {
                        p = QwpVarint.encode(p, 1_500L);
                        p = QwpVarint.encode(p, 3L);
                        p = QwpVarint.encode(p, 4L);
                    }
                    if (otherFields > 1) {
                        p = writeServiceAccount(p, "sa");
                    }
                    p = writeVariables(p, text);
                    Unsafe.putByte(p++, (byte) 0x7F); // trailing byte of a future field
                    decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                    Assert.assertEquals(42L, bindVars.getFunction(0).getLong(null));
                    TestUtils.assertEquals(text, decoder.variables);
                    Assert.assertEquals(otherFields > 0 ? 1_500L : 0L, decoder.timeoutMs);
                    Assert.assertEquals(otherFields > 0 ? 3L : 0L, decoder.skipRows);
                    Assert.assertEquals(otherFields > 0 ? 4L : Long.MAX_VALUE, decoder.maxRows);
                    TestUtils.assertEquals(otherFields > 1 ? "sa" : "", decoder.serviceAccount);
                    TestUtils.assertEquals("SELECT 1", decoder.sql);
                }
            }
        });
    }

    /**
     * A {@code variables} field the request does not carry whole is a protocol
     * error, and so is one that is not UTF-8: the decoder must not read past the
     * frame, nor run the query without the variables it declares.
     */
    @Test
    public void testVariablesRejectsMalformedField() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            // {field bytes after the flags, expected message}
            final Object[][] cases = {
                    {new byte[]{}, "QUERY_REQUEST: variables missing"},
                    // a lone continuation byte of the length
                    {new byte[]{(byte) 0x80}, "incomplete varint: buffer underflow"},
                    // 3 bytes declared, 2 sent
                    {new byte[]{3, '@', 'x'}, "QUERY_REQUEST: variables length out of range: 3"},
                    // a length of 2^64 - 1, which decodes negative
                    {new byte[]{-1, -1, -1, -1, -1, -1, -1, -1, -1, 1}, "QUERY_REQUEST: variables length out of range: -1"},
                    // a lone continuation byte, and an overlong encoding of '/'
                    {new byte[]{2, '@', (byte) 0x80}, "QUERY_REQUEST: variables contain invalid UTF-8"},
                    {new byte[]{2, (byte) 0xC0, (byte) 0xAF}, "QUERY_REQUEST: variables contain invalid UTF-8"},
            };
            for (Object[] c : cases) {
                int len = writeBindScaffold(buf, 0);
                long p = QwpVarint.encode(buf + len, QwpEgressMsgKind.QUERY_FLAG_VARIABLES);
                for (byte b : (byte[]) c[0]) {
                    Unsafe.putByte(p++, b);
                }
                try {
                    decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                    Assert.fail("malformed variables must not decode: " + c[1]);
                } catch (QwpParseException e) {
                    TestUtils.assertEquals((String) c[1], e.getFlyweightMessage());
                }
                Assert.assertEquals("a rejected request declares no variables", 0, decoder.variables.length());
            }
        });
    }

    /**
     * A request without the flag declares no variables, whatever bytes follow
     * the flags, and a pooled decoder does not hand the previous request's
     * variables to the next one, nor keep them past
     * {@link QwpEgressRequestDecoder#reset()}.
     */
    @Test
    public void testVariablesResetBetweenDecodes() throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 0);
            long p = QwpVarint.encode(buf + len, QwpEgressMsgKind.QUERY_FLAG_VARIABLES);
            p = writeVariables(p, "@x := 1");
            final int withVariables = (int) (p - buf);
            decoder.decodeQueryRequest(buf, withVariables, bindVars);
            TestUtils.assertEquals("@x := 1", decoder.variables);

            // flags without the bit, followed by what would be the variables
            len = writeBindScaffold(buf, 0);
            p = QwpVarint.encode(buf + len, QwpEgressMsgKind.QUERY_FLAG_STATS);
            p = writeVariables(p, "@x := 1");
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            Assert.assertEquals(0, decoder.variables.length());

            len = writeBindScaffold(buf, 0);
            p = QwpVarint.encode(buf + len, QwpEgressMsgKind.QUERY_FLAG_VARIABLES);
            p = writeVariables(p, "@x := 1");
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            TestUtils.assertEquals("@x := 1", decoder.variables);
            // no flags at all
            decoder.decodeQueryRequest(buf, writeBindScaffold(buf, 0), bindVars);
            Assert.assertEquals(0, decoder.variables.length());

            len = writeBindScaffold(buf, 0);
            p = QwpVarint.encode(buf + len, QwpEgressMsgKind.QUERY_FLAG_VARIABLES);
            p = writeVariables(p, "@x := 1");
            decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
            decoder.reset();
            Assert.assertEquals(0, decoder.variables.length());
        });
    }

    private static void assertRowWindowRejected(int flag, long value, String expectedMessage) throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 0);
            long p = buf + len;
            p = QwpVarint.encode(p, flag);
            p = QwpVarint.encode(p, value);
            try {
                decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                Assert.fail("negative row window value must be rejected: " + value);
            } catch (QwpParseException e) {
                TestUtils.assertEquals(expectedMessage, e.getFlyweightMessage());
            }
        });
    }

    private static BindVariableServiceImpl newBindVars() {
        return new BindVariableServiceImpl(new DefaultTestCairoConfiguration(temp.getRoot().getAbsolutePath()));
    }

    /**
     * Decodes a request whose query_flags carry {@link QwpEgressMsgKind#QUERY_FLAG_TIMEOUT}
     * followed by whatever {@code timeoutField} writes, and asserts the decoder
     * rejects it -- with {@code expectedMessage} in the error when not null --
     * leaving no timeout behind.
     */
    private static void assertRejectsQueryTimeout(String expectedMessage, TimeoutFieldWriter timeoutField) throws Exception {
        runWithBuf(64, (buf, bindVars, decoder) -> {
            int len = writeBindScaffold(buf, 0);
            long p = buf + len;
            p = QwpVarint.encode(p, QwpEgressMsgKind.QUERY_FLAG_TIMEOUT);
            p = timeoutField.write(p);
            try {
                decoder.decodeQueryRequest(buf, (int) (p - buf), bindVars);
                Assert.fail("a malformed timeout_ms must not decode");
            } catch (QwpParseException e) {
                if (expectedMessage != null) {
                    TestUtils.assertContains(e.getFlyweightMessage(), expectedMessage);
                }
            }
            Assert.assertEquals(0L, decoder.timeoutMs);
        });
    }

    /**
     * Allocates a native buffer of {@code bufSize} bytes, runs the callback with it, a
     * fresh bind-variable service and decoder, and frees the buffer. All wrapped in
     * assertMemoryLeak.
     */
    private static void runWithBuf(int bufSize, DecoderBody body) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            BindVariableServiceImpl bindVars = newBindVars();
            QwpEgressRequestDecoder decoder = new QwpEgressRequestDecoder();
            long buf = Unsafe.malloc(bufSize, MemoryTag.NATIVE_DEFAULT);
            try {
                body.run(buf, bindVars, decoder);
            } finally {
                Unsafe.free(buf, bufSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    private static int writeBindScaffold(long buf, int bindCount) {
        byte[] sql = "SELECT 1".getBytes(StandardCharsets.UTF_8);
        return writeQueryRequest(buf, 1L, sql, 0L, bindCount);
    }

    private static long writeNonNullBind(long p, byte type) {
        Unsafe.putByte(p++, type);
        Unsafe.putByte(p++, (byte) 0);
        return p;
    }

    private static long writeServiceAccount(long p, String name) {
        return writeUtf8Field(p, name);
    }

    /**
     * Writes a field as {@code varint_len+utf8}, the layout of
     * {@code service_account} and {@code variables}.
     */
    private static long writeUtf8Field(long p, String text) {
        final byte[] utf8 = text.getBytes(StandardCharsets.UTF_8);
        p = QwpVarint.encode(p, utf8.length);
        for (byte b : utf8) {
            Unsafe.putByte(p++, b);
        }
        return p;
    }

    private static long writeVariables(long p, String text) {
        return writeUtf8Field(p, text);
    }

    private static long writeNullBind(long p, byte type) {
        Unsafe.putByte(p++, type);
        Unsafe.putByte(p++, (byte) 1); // null_flag
        Unsafe.putByte(p++, (byte) 1); // bitmap bit 0 set
        return p;
    }

    /**
     * Writes msg_kind + requestId + sql_len + sql + initial_credit + bind_count.
     * Bind bodies are appended by the caller.
     */
    private static int writeQueryRequest(long buf, long requestId, byte[] sql, long initialCredit, int bindCount) {
        long p = buf;
        Unsafe.putByte(p++, QwpEgressMsgKind.QUERY_REQUEST);
        Unsafe.putLong(p, requestId);
        p += 8;
        p = QwpVarint.encode(p, sql.length);
        for (byte b : sql) Unsafe.putByte(p++, b);
        p = QwpVarint.encode(p, initialCredit);
        p = QwpVarint.encode(p, bindCount);
        return (int) (p - buf);
    }

    @FunctionalInterface
    private interface DecoderBody {
        void run(long buf, BindVariableServiceImpl bindVars, QwpEgressRequestDecoder decoder) throws Exception;
    }

    @FunctionalInterface
    private interface TimeoutFieldWriter {
        long write(long p);
    }
}
