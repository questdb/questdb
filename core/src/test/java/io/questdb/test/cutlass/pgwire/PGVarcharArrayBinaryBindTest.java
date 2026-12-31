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

package io.questdb.test.cutlass.pgwire;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.cutlass.pgwire.PGMessageProcessingException;
import io.questdb.cutlass.pgwire.PGNonNullVarcharArrayView;
import io.questdb.cutlass.pgwire.PGPipelineEntry;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Utf8s;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public class PGVarcharArrayBinaryBindTest extends BasePGTest {
    private static final int PG_OID_TEXT = 25;
    private static final int PG_OID_TEXT_ARRAY = 1009;
    private static final int PG_OID_VARCHAR = RawPGClient.PG_OID_VARCHAR;
    private static final int PG_OID_VARCHAR_ARRAY = RawPGClient.PG_OID_VARCHAR_ARRAY;

    @Test
    public void testAppendToMemFlatRespectsOffset() throws Exception {
        assertMemoryLeak(() -> {
            byte[] elements = encodeElements("alpha", null, "café", "🚀");
            long buf = Unsafe.malloc(elements.length, MemoryTag.NATIVE_DEFAULT);
            try (
                    PGPipelineEntry entry = new PGPipelineEntry(engine);
                    MemoryCARWImpl mem = new MemoryCARWImpl(1024, 1, MemoryTag.NATIVE_DEFAULT)
            ) {
                copyToNative(buf, elements);
                PGNonNullVarcharArrayView view = new PGNonNullVarcharArrayView();
                view.addDimLen(4);
                view.setPtrAndBuildOffsetIndex(buf, buf + elements.length, entry);

                view.appendToMemFlat(mem, 0, 2);
                Assert.assertEquals("alpha", readMemUtf8(mem));

                mem.truncate();
                view.appendToMemFlat(mem, 1, 3);
                Assert.assertEquals("café🚀", readMemUtf8(mem));

                mem.truncate();
                view.appendToMemFlat(mem, 2, 2);
                Assert.assertEquals("café🚀", readMemUtf8(mem));

                mem.truncate();
                view.appendToMemFlat(mem, 3, 1);
                Assert.assertEquals("🚀", readMemUtf8(mem));
            } finally {
                Unsafe.free(buf, elements.length, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testHeaderValidationErrors() throws Exception {
        assertWithPgServerExtendedBinaryOnly((_, _, _, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                for (int valueSize : new int[]{0, 12, 16, 19}) {
                    assertBindError(
                            client,
                            PG_OID_VARCHAR_ARRAY,
                            new byte[valueSize],
                            "malformed varchar array header [valueSize=" + valueSize + ']'
                    );
                }

                for (int dims : new int[]{0, 2, -1}) {
                    assertBindError(
                            client,
                            PG_OID_VARCHAR_ARRAY,
                            arrayPayload(dims, 0, PG_OID_VARCHAR, 0, 1),
                            "varchar arrays must be 1-dimensional [dimensions=" + dims + ']'
                    );
                }

                assertBindError(
                        client,
                        PG_OID_VARCHAR_ARRAY,
                        arrayPayload(1, 0, RawPGClient.PG_OID_INT4, 0, 1),
                        "invalid component type for varchar array [componentOid=" + RawPGClient.PG_OID_INT4 + ']'
                );

                assertBindError(
                        client,
                        PG_OID_VARCHAR_ARRAY,
                        arrayPayload(1, 0, PG_OID_VARCHAR, -1, 1),
                        "array dimension size cannot be negative [size=-1]"
                );
                assertBindError(
                        client,
                        PG_OID_TEXT_ARRAY,
                        arrayPayload(1, 0, PG_OID_TEXT, Integer.MIN_VALUE, 1),
                        "array dimension size cannot be negative [size=" + Integer.MIN_VALUE + ']'
                );
            }
        });
    }

    @Test
    public void testHugeDimensionSizeRejectedWithoutOom() throws Exception {
        assertWithPgServerExtendedBinaryOnly((_, _, _, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                // Header claims Integer.MAX_VALUE elements with empty payload (~16 GiB if allocated up front)
                assertBindError(
                        client,
                        PG_OID_VARCHAR_ARRAY,
                        arrayPayload(1, 0, PG_OID_VARCHAR, Integer.MAX_VALUE, 1),
                        "malformed varchar array payload [elementCount=" + Integer.MAX_VALUE + ", payloadSize=0]"
                );

                assertBindError(
                        client,
                        PG_OID_TEXT_ARRAY,
                        arrayPayload(1, 0, PG_OID_TEXT, 1_000_000_000, 1),
                        "malformed varchar array payload [elementCount=1000000000, payloadSize=0]"
                );

                assertBindError(
                        client,
                        PG_OID_VARCHAR_ARRAY,
                        arrayPayload(1, 0, PG_OID_VARCHAR, 1, 1),
                        "malformed varchar array payload [elementCount=1, payloadSize=0]"
                );

                // One byte short of the minimum 2 * 4-byte element headers
                assertBindError(
                        client,
                        PG_OID_VARCHAR_ARRAY,
                        arrayPayload(1, 0, PG_OID_VARCHAR, 2, 1, new byte[7]),
                        "malformed varchar array payload [elementCount=2, payloadSize=7]"
                );
            }
        });
    }

    @Test
    public void testInvalidUtf8Rejected() throws Exception {
        assertWithPgServerExtendedBinaryOnly((_, _, _, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                byte[][] invalidSequences = new byte[][]{
                        new byte[]{(byte) 0xFF},                         // invalid leading byte
                        new byte[]{(byte) 0x80},                         // lone continuation byte
                        new byte[]{(byte) 0xC2},                         // truncated 2-byte sequence
                        new byte[]{(byte) 0xE2, (byte) 0x82},            // truncated 3-byte sequence
                        new byte[]{(byte) 0xC0, (byte) 0xAF},            // overlong encoding
                        new byte[]{(byte) 0xED, (byte) 0xA0, (byte) 0x80} // UTF-16 surrogate
                };

                for (byte[] badBytes : invalidSequences) {
                    assertBindError(
                            client,
                            PG_OID_VARCHAR_ARRAY,
                            arrayPayload(1, 0, PG_OID_VARCHAR, 1, 1, rawElement(badBytes.length, badBytes)),
                            "invalid UTF8 encoding for varchar array element [index=0]"
                    );
                }

                byte[] truncatedEmoji = new byte[]{(byte) 0xF0, (byte) 0x9F}; // truncated 4-byte sequence
                assertBindError(
                        client,
                        PG_OID_TEXT_ARRAY,
                        arrayPayload(
                                1, 0, PG_OID_TEXT, 2, 1,
                                concat(encodeElements("ok"), rawElement(truncatedEmoji.length, truncatedEmoji))
                        ),
                        "invalid UTF8 encoding for varchar array element [index=1]"
                );
            }
        });
    }

    @Test
    public void testNegativeElementLengthRejected() throws Exception {
        assertWithPgServerExtendedBinaryOnly((_, _, _, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                // -1 encodes NULL; -4 would stall ptr, -1_000 would rewind it
                for (int badLen : new int[]{-2, -4, -1_000, Integer.MIN_VALUE}) {
                    assertBindError(
                            client,
                            PG_OID_VARCHAR_ARRAY,
                            arrayPayload(1, 0, PG_OID_VARCHAR, 1, 1, rawElement(badLen)),
                            "invalid varchar array element length [index=0, length=" + badLen + ", remaining=0]"
                    );
                }

                assertBindError(
                        client,
                        PG_OID_VARCHAR_ARRAY,
                        arrayPayload(1, 0, PG_OID_VARCHAR, 2, 1, concat(encodeElements("ok"), rawElement(-4))),
                        "invalid varchar array element length [index=1, length=-4, remaining=0]"
                );
            }
        });
    }

    @Test
    public void testOversizedElementLengthRejected() throws Exception {
        assertWithPgServerExtendedBinaryOnly((_, _, _, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                // Integer.MAX_VALUE - 3 overflows Integer.BYTES + elementLen in 32-bit arithmetic
                for (int badLen : new int[]{Integer.MAX_VALUE, Integer.MAX_VALUE - 3}) {
                    assertBindError(
                            client,
                            PG_OID_VARCHAR_ARRAY,
                            arrayPayload(1, 0, PG_OID_VARCHAR, 1, 1, rawElement(badLen)),
                            "invalid varchar array element length [index=0, length=" + badLen + ", remaining=0]"
                    );
                }

                assertBindError(
                        client,
                        PG_OID_VARCHAR_ARRAY,
                        arrayPayload(1, 0, PG_OID_VARCHAR, 1, 1, rawElement(4, (byte) 'a', (byte) 'b', (byte) 'c')),
                        "invalid varchar array element length [index=0, length=4, remaining=3]"
                );

                assertBindError(
                        client,
                        PG_OID_TEXT_ARRAY,
                        arrayPayload(
                                1, 0, PG_OID_TEXT, 2, 1,
                                concat(encodeElements("hi"), rawElement(3, (byte) 'x', (byte) 'y'))
                        ),
                        "invalid varchar array element length [index=1, length=3, remaining=2]"
                );
            }
        });
    }

    @Test
    public void testReuseAfterRejectedBindsOnNamedStatementAndMultiParam() throws Exception {
        assertWithPgServerExtendedBinaryOnly((_, _, _, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                client.sendParse("s_va", "SELECT $1 AS arr", 1, 1, PG_OID_VARCHAR_ARRAY);
                client.sync();
                client.readRowsToReadyForQuery();

                sendBinaryParams(
                        client, "", "s_va",
                        validArrayPayload(PG_OID_VARCHAR, 1, "alpha", null, "\uD83D\uDE80")
                );
                client.execute("");
                client.sync();
                assertSingleValue(client.readRowsToReadyForQuery(), "{alpha,NULL,\uD83D\uDE80}");

                assertStatementBindError(
                        client, "s_va",
                        arrayPayload(1, 0, PG_OID_VARCHAR, Integer.MAX_VALUE, 1),
                        "malformed varchar array payload [elementCount=" + Integer.MAX_VALUE + ", payloadSize=0]"
                );
                assertStatementBindError(
                        client, "s_va",
                        arrayPayload(1, 0, PG_OID_VARCHAR, 1, 1, rawElement(-4)),
                        "invalid varchar array element length [index=0, length=-4, remaining=0]"
                );
                assertStatementBindError(
                        client, "s_va",
                        arrayPayload(1, 0, PG_OID_VARCHAR, 1, 1, rawElement(Integer.MAX_VALUE)),
                        "invalid varchar array element length [index=0, length=" + Integer.MAX_VALUE + ", remaining=0]"
                );
                assertStatementBindError(
                        client, "s_va",
                        arrayPayload(1, 0, PG_OID_VARCHAR, 2, 1, encodeElements("abcd")),
                        "truncated varchar array element header [index=1, remaining=0]"
                );
                assertStatementBindError(
                        client, "s_va",
                        arrayPayload(1, 0, PG_OID_VARCHAR, 1, 1, concat(encodeElements((String) null), new byte[]{0, 0})),
                        "unexpected array size [expected=6, actual=4]"
                );

                sendBinaryParams(
                        client, "", "s_va",
                        validArrayPayload(PG_OID_VARCHAR, 0, "beta", "", "\u00E9")
                );
                client.execute("");
                client.sync();
                assertSingleValue(client.readRowsToReadyForQuery(), "{beta,,\u00E9}");

                client.closeStatement("s_va");
                client.sync();
                client.readRowsToReadyForQuery();

                client.sendParse("s_two", "SELECT $1 AS a, $2 AS b", 2, 2, PG_OID_VARCHAR_ARRAY);
                client.sync();
                client.readRowsToReadyForQuery();

                byte[] goodFirst = validArrayPayload(PG_OID_VARCHAR, 0, "first");
                byte[] badSecond = arrayPayload(1, 0, PG_OID_VARCHAR, 1, 1, rawElement(999));
                sendBinaryParams(client, "", "s_two", goodFirst, badSecond);
                client.execute("");
                client.sync();
                TestUtils.assertContains(
                        client.readErrorToReadyForQuery(),
                        "invalid varchar array element length [index=0, length=999, remaining=0]"
                );

                byte[] goodSecond = validArrayPayload(PG_OID_TEXT, 1, null, "second");
                sendBinaryParams(client, "", "s_two", goodFirst, goodSecond);
                client.execute("");
                client.sync();
                ObjList<ObjList<String>> rows = client.readRowsToReadyForQuery();
                Assert.assertEquals(1, rows.size());
                Assert.assertEquals(2, rows.getQuick(0).size());
                Assert.assertEquals("{first}", rows.getQuick(0).getQuick(0));
                Assert.assertEquals("{NULL,second}", rows.getQuick(0).getQuick(1));

                client.assertHealthy();
            }
        });
    }

    @Test
    public void testTrailingBytesRejected() throws Exception {
        assertWithPgServerExtendedBinaryOnly((_, _, _, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                assertBindError(
                        client,
                        PG_OID_VARCHAR_ARRAY,
                        arrayPayload(1, 0, PG_OID_VARCHAR, 0, 1, new byte[4]),
                        "unexpected array size [expected=4, actual=0]"
                );

                assertBindError(
                        client,
                        PG_OID_VARCHAR_ARRAY,
                        arrayPayload(1, 0, PG_OID_VARCHAR, 1, 1, concat(encodeElements("abc"), new byte[]{'z'})),
                        "unexpected array size [expected=8, actual=7]"
                );

                assertBindError(
                        client,
                        PG_OID_VARCHAR_ARRAY,
                        arrayPayload(1, 0, PG_OID_VARCHAR, 1, 1, concat(encodeElements((String) null), new byte[]{1, 2})),
                        "unexpected array size [expected=6, actual=4]"
                );
            }
        });
    }

    @Test
    public void testTruncatedElementHeaderRejected() throws Exception {
        assertWithPgServerExtendedBinaryOnly((_, _, _, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                assertBindError(
                        client,
                        PG_OID_VARCHAR_ARRAY,
                        arrayPayload(1, 0, PG_OID_VARCHAR, 2, 1, encodeElements("abcd")),
                        "truncated varchar array element header [index=1, remaining=0]"
                );

                assertBindError(
                        client,
                        PG_OID_VARCHAR_ARRAY,
                        arrayPayload(1, 0, PG_OID_VARCHAR, 2, 1, concat(encodeElements("a"), new byte[]{0, 0, 0})),
                        "truncated varchar array element header [index=1, remaining=3]"
                );

                assertBindError(
                        client,
                        PG_OID_TEXT_ARRAY,
                        arrayPayload(1, 0, PG_OID_TEXT, 3, 1, concat(encodeElements(null, "xy"), new byte[]{0, 0})),
                        "truncated varchar array element header [index=2, remaining=2]"
                );
            }
        });
    }

    @Test
    public void testUninitializedViewGetVarcharAtOutOfBounds() {
        PGNonNullVarcharArrayView view = new PGNonNullVarcharArrayView();
        try {
            view.getVarcharAt(0);
            Assert.fail("expected CairoException");
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "array index out of bounds [index=0, length=0]");
        }
        try {
            view.getVarcharAt(-1);
            Assert.fail("expected CairoException");
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "array index out of bounds [index=-1, length=0]");
        }
    }

    @Test
    public void testValidBinaryVarcharAndTextArrays() throws Exception {
        assertWithPgServerExtendedBinaryOnly((_, _, _, port) -> {
            execute("CREATE TABLE t (id INT, v VARCHAR, s STRING, sym SYMBOL)");
            execute("""
                    INSERT INTO t VALUES
                        (1, 'ascii', 'ascii', 'ascii'),
                        (2, '', '', ''),
                        (3, NULL, NULL, NULL),
                        (4, 'café', 'café', 'café'),
                        (5, '❤️hello', '❤️hello', '❤️hello'),
                        (6, '🚀', '🚀', '🚀'),
                        (7, 'other', 'other', 'other')
                    """);

            try (RawPGClient client = new RawPGClient(port)) {
                assertValidSelect(client, PG_OID_VARCHAR_ARRAY, validArrayPayload(PG_OID_VARCHAR, 0), "{}");
                assertValidSelect(client, PG_OID_TEXT_ARRAY, validArrayPayload(PG_OID_TEXT, 0), "{}");

                assertValidSelect(client, PG_OID_VARCHAR_ARRAY, validArrayPayload(PG_OID_VARCHAR, 0, ""), "{}");
                assertValidSelect(client, PG_OID_VARCHAR_ARRAY, validArrayPayload(PG_OID_VARCHAR, 1, (String) null), "{NULL}");
                assertValidSelect(client, PG_OID_VARCHAR_ARRAY, validArrayPayload(PG_OID_VARCHAR, 0, "abc"), "{abc}");
                assertValidSelect(client, PG_OID_TEXT_ARRAY, validArrayPayload(PG_OID_TEXT, 0, "café"), "{café}");
                assertValidSelect(client, PG_OID_VARCHAR_ARRAY, validArrayPayload(PG_OID_VARCHAR, 0, "❤️hello"), "{❤️hello}");
                assertValidSelect(client, PG_OID_TEXT_ARRAY, validArrayPayload(PG_OID_TEXT, 0, "🚀"), "{🚀}");

                // hasNull=0 with a NULL element checks that the server does not trust the header flag
                byte[] mixedHasNull0 = validArrayPayload(PG_OID_VARCHAR, 0, null, "", "ascii", "café", "❤️hello", "🚀");
                assertValidSelect(client, PG_OID_VARCHAR_ARRAY, mixedHasNull0, "{NULL,,ascii,café,❤️hello,🚀}");

                byte[] mixedHasNull1 = validArrayPayload(PG_OID_TEXT, 1, "ascii", null, "", "🚀");
                assertValidSelect(client, PG_OID_TEXT_ARRAY, mixedHasNull1, "{ascii,NULL,,🚀}");

                // Empty string "" (len=0) and NULL (len=-1) remain distinct in VARCHAR filters
                client.sendParse("", "SELECT id FROM t WHERE v IN ($1) ORDER BY id", 1, 1, PG_OID_VARCHAR_ARRAY);
                sendBinaryParams(client, "", "", validArrayPayload(PG_OID_VARCHAR, 0, ""));
                client.execute("");
                client.sync();
                assertSingleValue(client.readRowsToReadyForQuery(), "2");

                client.sendParse("", "SELECT id FROM t WHERE v IN ($1) ORDER BY id", 1, 1, PG_OID_VARCHAR_ARRAY);
                sendBinaryParams(client, "", "", validArrayPayload(PG_OID_VARCHAR, 1, (String) null));
                client.execute("");
                client.sync();
                assertSingleValue(client.readRowsToReadyForQuery(), "3");

                for (String col : new String[]{"v", "s", "sym"}) {
                    client.sendParse("", "SELECT id FROM t WHERE " + col + " IN ($1) ORDER BY id", 1, 1, PG_OID_VARCHAR_ARRAY);
                    sendBinaryParams(client, "", "", mixedHasNull0);
                    client.execute("");
                    client.sync();
                    ObjList<ObjList<String>> rows = client.readRowsToReadyForQuery();
                    Assert.assertEquals("column=" + col, 6, rows.size());
                    for (int i = 0; i < 6; i++) {
                        Assert.assertEquals(Integer.toString(i + 1), rows.getQuick(i).getQuick(0));
                    }

                    client.sendParse("", "SELECT id FROM t WHERE " + col + " IN ($1) ORDER BY id", 1, 1, PG_OID_TEXT_ARRAY);
                    sendBinaryParams(client, "", "", validArrayPayload(PG_OID_TEXT, 0));
                    client.execute("");
                    client.sync();
                    Assert.assertEquals("column=" + col, 0, client.readRowsToReadyForQuery().size());
                }

                client.assertHealthy();
            }
        });
    }

    @Test
    public void testViewClearedOnPartialFailureAndInvalidBounds() throws Exception {
        assertMemoryLeak(() -> {
            byte[] validElements = encodeElements("first", "second");
            long validBuf = Unsafe.malloc(validElements.length, MemoryTag.NATIVE_DEFAULT);
            try (PGPipelineEntry entry = new PGPipelineEntry(engine)) {
                copyToNative(validBuf, validElements);

                PGNonNullVarcharArrayView view = new PGNonNullVarcharArrayView();
                // Populate first so elementOffsets retains native pointers in its backing array across clear()
                view.addDimLen(2);
                view.setPtrAndBuildOffsetIndex(validBuf, validBuf + validElements.length, entry);
                Assert.assertEquals("first", view.getVarcharAt(0).toString());
                Assert.assertEquals("second", view.getVarcharAt(1).toString());

                byte[] midTruncated = encodeElements("abcd");
                assertFailedSetPtrClearsView(
                        new PGNonNullVarcharArrayView(), 2, midTruncated, entry,
                        "truncated varchar array element header [index=1, remaining=0]"
                );
                assertFailedSetPtrClearsView(
                        view, 2, midTruncated, entry,
                        "truncated varchar array element header [index=1, remaining=0]"
                );
                assertFailedSetPtrClearsView(
                        view, 2, concat(encodeElements("ok"), rawElement(-2)), entry,
                        "invalid varchar array element length [index=1, length=-2, remaining=0]"
                );
                assertFailedSetPtrClearsView(
                        view, 2, concat(encodeElements("ok"), rawElement(999)), entry,
                        "invalid varchar array element length [index=1, length=999, remaining=0]"
                );
                assertFailedSetPtrClearsView(
                        view, 2, concat(encodeElements("ok"), rawElement(1, (byte) 0xFF)), entry,
                        "invalid UTF8 encoding for varchar array element [index=1]"
                );

                byte[] trailingBytes = concat(validElements, new byte[]{'x'});
                assertFailedSetPtrClearsView(
                        view, 2, trailingBytes, entry,
                        "unexpected array size [expected=" + trailingBytes.length + ", actual=" + validElements.length + ']'
                );

                assertFailedSetPtrClearsView(
                        view, -1, validBuf, validBuf + validElements.length, entry,
                        "malformed varchar array payload [elementCount=-1, payloadSize=" + validElements.length + ']'
                );
                // hi < lo (negative payloadSize)
                assertFailedSetPtrClearsView(
                        view, 1, validBuf + 4, validBuf, entry,
                        "malformed varchar array payload [elementCount=1, payloadSize=-4]"
                );

                view.addDimLen(2);
                view.setPtrAndBuildOffsetIndex(validBuf, validBuf + validElements.length, entry);
                Assert.assertEquals("first", view.getVarcharAt(0).toString());
                Assert.assertEquals("second", view.getVarcharAt(1).toString());
            } finally {
                Unsafe.free(validBuf, validElements.length, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    private static byte[] arrayPayload(
            int dimensions,
            int hasNull,
            int componentOid,
            int dimensionSize,
            int lowerBound,
            byte... elementBytes
    ) {
        ByteBuffer buf = ByteBuffer.allocate(5 * Integer.BYTES + elementBytes.length);
        buf.putInt(dimensions);
        buf.putInt(hasNull);
        buf.putInt(componentOid);
        buf.putInt(dimensionSize);
        buf.putInt(lowerBound);
        buf.put(elementBytes);
        return buf.array();
    }

    private static void assertBindError(
            RawPGClient client,
            int paramOid,
            byte[] paramPayload,
            String expectedError
    ) throws IOException {
        client.sendParse("", "SELECT $1 AS arr", 1, 1, paramOid);
        assertStatementBindError(client, "", paramPayload, expectedError);
        client.assertHealthy();
    }

    private static void assertFailedSetPtrClearsView(
            PGNonNullVarcharArrayView view,
            int dimLen,
            byte[] payload,
            PGPipelineEntry entry,
            String expectedError
    ) {
        long buf = Unsafe.malloc(payload.length, MemoryTag.NATIVE_DEFAULT);
        try {
            copyToNative(buf, payload);
            assertFailedSetPtrClearsView(view, dimLen, buf, buf + payload.length, entry, expectedError);
        } finally {
            Unsafe.free(buf, payload.length, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static void assertFailedSetPtrClearsView(
            PGNonNullVarcharArrayView view,
            int dimLen,
            long lo,
            long hi,
            PGPipelineEntry entry,
            String expectedError
    ) {
        view.clear();
        view.addDimLen(dimLen);
        try {
            view.setPtrAndBuildOffsetIndex(lo, hi, entry);
            Assert.fail("expected PGMessageProcessingException");
        } catch (PGMessageProcessingException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), expectedError);
        } finally {
            entry.close();
        }
        Assert.assertEquals(ColumnType.UNDEFINED, view.getType());
        for (int idx : new int[]{0, 1}) {
            try {
                view.getVarcharAt(idx);
                Assert.fail("expected CairoException for index=" + idx);
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "array index out of bounds [index=" + idx + ", length=0]");
            }
        }
    }

    private static void assertSingleValue(ObjList<ObjList<String>> rows, String expected) {
        Assert.assertEquals(1, rows.size());
        Assert.assertEquals(1, rows.getQuick(0).size());
        Assert.assertEquals(expected, rows.getQuick(0).getQuick(0));
    }

    private static void assertStatementBindError(
            RawPGClient client,
            String statement,
            byte[] paramPayload,
            String expectedError
    ) throws IOException {
        sendBinaryParams(client, "", statement, paramPayload);
        client.execute("");
        client.sync();
        TestUtils.assertContains(client.readErrorToReadyForQuery(), expectedError);
    }

    private static void assertValidSelect(
            RawPGClient client,
            int paramOid,
            byte[] paramPayload,
            String expected
    ) throws IOException {
        client.sendParse("", "SELECT $1 AS arr", 1, 1, paramOid);
        sendBinaryParams(client, "", "", paramPayload);
        client.execute("");
        client.sync();
        assertSingleValue(client.readRowsToReadyForQuery(), expected);
    }

    private static byte[] concat(byte[]... parts) {
        int total = 0;
        for (byte[] part : parts) {
            total += part.length;
        }
        ByteBuffer buf = ByteBuffer.allocate(total);
        for (byte[] part : parts) {
            buf.put(part);
        }
        return buf.array();
    }

    private static void copyToNative(long addr, byte[] bytes) {
        for (int i = 0; i < bytes.length; i++) {
            Unsafe.putByte(addr + i, bytes[i]);
        }
    }

    private static byte[] encodeElements(String... values) {
        byte[][] encoded = new byte[values.length][];
        int elemBytes = 0;
        for (int i = 0; i < values.length; i++) {
            elemBytes += Integer.BYTES;
            if (values[i] != null) {
                encoded[i] = values[i].getBytes(StandardCharsets.UTF_8);
                elemBytes += encoded[i].length;
            }
        }
        ByteBuffer buf = ByteBuffer.allocate(elemBytes);
        for (byte[] bytes : encoded) {
            if (bytes == null) {
                buf.putInt(-1);
            } else {
                buf.putInt(bytes.length);
                buf.put(bytes);
            }
        }
        return buf.array();
    }

    private static byte[] rawElement(int declaredLen, byte... data) {
        ByteBuffer buf = ByteBuffer.allocate(Integer.BYTES + data.length);
        buf.putInt(declaredLen);
        buf.put(data);
        return buf.array();
    }

    private static String readMemUtf8(MemoryCARWImpl mem) {
        long len = mem.getAppendOffset();
        if (len == 0) {
            return "";
        }
        return Utf8s.stringFromUtf8Bytes(mem.addressOf(0), mem.addressOf(0) + len);
    }

    private static void sendBinaryParams(
            RawPGClient client,
            String portal,
            String statement,
            byte[]... payloads
    ) throws IOException {
        int totalPayloadBytes = 0;
        for (byte[] payload : payloads) {
            totalPayloadBytes += Integer.BYTES + payload.length;
        }
        ByteBuffer rest = ByteBuffer.allocate(
                Short.BYTES               // single format code applying to all params
                        + Short.BYTES     // parameter value count
                        + totalPayloadBytes
                        + Short.BYTES     // result format code count (0 = default text)
        );
        rest.putShort(RawPGClient.FORMAT_BINARY);
        rest.putShort((short) payloads.length);
        for (byte[] payload : payloads) {
            rest.putInt(payload.length);
            rest.put(payload);
        }
        rest.putShort((short) 0);
        client.sendRawBind(portal, statement, 1, rest.array());
    }

    private static byte[] validArrayPayload(int componentOid, int hasNull, String... values) {
        return arrayPayload(1, hasNull, componentOid, values.length, 1, encodeElements(values));
    }
}
