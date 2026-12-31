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
import io.questdb.cutlass.pgwire.PGConnectionContext;
import io.questdb.cutlass.pgwire.PGMessageProcessingException;
import io.questdb.cutlass.pgwire.PGNonNullBinaryArrayView;
import io.questdb.cutlass.pgwire.PGOids;
import io.questdb.cutlass.pgwire.PGPipelineEntry;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public class PGProtocolFramingAndBinaryBindTest extends BasePGTest {
    private static final int INIT_CANCEL_REQUEST = 80_877_102;
    private static final int INIT_STARTUP_MESSAGE = 196_608;
    private static final short NUMERIC_NAN = (short) 0xC000;
    private static final short NUMERIC_NEG = 0x4000;
    private static final short NUMERIC_POS = 0x0000;

    @Test
    public void testCharBinaryBindEmptyAndInvalidUtf8() throws Exception {
        assertWithPgServerExtendedBinaryOnly((_, _, _, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                client.sendParse("s_ch", "SELECT $1::CHAR AS c", 1, 1, RawPGClient.PG_OID_CHAR);
                client.sync();
                client.readRowsToReadyForQuery();

                // Empty 0-byte binary CHAR must not throw StringIndexOutOfBoundsException
                client.sendBinaryParams("", "s_ch", new byte[0]);
                client.execute("");
                client.sync();
                assertSingleValue(client.readRowsToReadyForQuery(), null);

                client.sendBinaryParams("", "s_ch", "A".getBytes(StandardCharsets.UTF_8));
                client.execute("");
                client.sync();
                assertSingleValue(client.readRowsToReadyForQuery(), "A");

                client.sendBinaryParams("", "s_ch", "\u00E9".getBytes(StandardCharsets.UTF_8));
                client.execute("");
                client.sync();
                assertSingleValue(client.readRowsToReadyForQuery(), "\u00E9");

                assertStatementBindError(
                        client,
                        "s_ch",
                        new byte[]{(byte) 0xFF},
                        "invalid char UTF8 bytes [variableIndex=0]"
                );

                client.assertHealthy();
            }
        });
    }

    @Test
    public void testFiveByteCloseDescribeAndUnterminatedCStrings() throws Exception {
        assertWithPgServerExtendedBinaryOnly((_, _, _, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                // Close ('C') with target byte only or unterminated name
                assertRawFrameError(client, 'C', 5, "bad prepared statement name length", (byte) 'S');
                assertRawFrameError(client, 'C', 5, "bad prepared portal name length (close)", (byte) 'P');
                assertRawFrameError(client, 'C', 5, "invalid type for close message [type=90]", (byte) 'Z');
                assertRawFrameError(client, 'C', 7, "bad prepared statement name length", (byte) 'S', (byte) 's', (byte) '1');

                // Describe ('D') with target byte only or invalid target type
                assertRawFrameError(client, 'D', 5, "bad prepared statement name length (describe)", (byte) 'S');
                assertRawFrameError(client, 'D', 5, "bad prepared statement name length (describe)", (byte) 'P');
                assertRawFrameError(client, 'D', 5, "invalid type for describe message [type=90]", (byte) 'Z');

                // Parse ('P') with unterminated statement name or missing/unterminated query text
                assertRawFrameError(client, 'P', 6, "bad prepared statement name length (parse)", (byte) 's', (byte) '1');
                assertRawFrameError(client, 'P', 5, "bad query text length", (byte) 0);
                assertRawFrameError(
                        client,
                        'P',
                        13,
                        "bad query text length",
                        concat(new byte[]{0}, "SELECT 1".getBytes(StandardCharsets.UTF_8))
                );

                // Bind ('B') with empty portal name and 0 bytes left for statement name
                assertRawFrameError(client, 'B', 5, "bad prepared statement name length [msgType='B']", (byte) 0);

                // Execute ('E') with unterminated portal name
                assertRawFrameError(client, 'E', 6, "bad portal name length (execute)", (byte) 'p', (byte) '1');

                // Simple Query ('Q') with unterminated SQL (no trailing NUL)
                byte[] noNullSql = "SELECT 1".getBytes(StandardCharsets.UTF_8);
                client.sendRawFrame('Q', Integer.BYTES + noNullSql.length, noNullSql);
                TestUtils.assertContains(client.readErrorToReadyForQuery(), "bad query text length");

                // Simple Query ('Q') with valid empty query "\0"
                client.sendRawFrame('Q', 5, (byte) 0);
                Assert.assertEquals(0, client.readRowsToReadyForQuery().size());

                client.assertHealthy();
            }
        });
    }

    @Test
    public void testFloat8ArrayDirectNativeBoundaryNoOobAndClearsOnError() throws Exception {
        assertMemoryLeak(() -> {
            try (PGPipelineEntry entry = new PGPipelineEntry(engine)) {
                PGNonNullBinaryArrayView view = new PGNonNullBinaryArrayView();

                // Exact-sized buffers for unaligned lengths 1, 2, 3 (shorter than 4-byte element header)
                for (int len : new int[]{1, 2, 3}) {
                    long buf = Unsafe.malloc(len, MemoryTag.NATIVE_DEFAULT);
                    try {
                        for (int i = 0; i < len; i++) {
                            Unsafe.putByte(buf + i, (byte) 0x7F);
                        }
                        view.clear();
                        view.addDimLen(1);
                        assertArrayViewError(
                                view,
                                buf,
                                buf + len,
                                PGOids.PG_FLOAT8,
                                entry,
                                PGMessageProcessingException.class,
                                "unexpected array size [expected=12, actual=" + len + ']'
                        );
                    } finally {
                        Unsafe.free(buf, len, MemoryTag.NATIVE_DEFAULT);
                    }
                }

                // Exact-sized buffers for 1 valid 12-byte element + 1, 2, or 3 trailing bytes
                for (int trailing : new int[]{1, 2, 3}) {
                    byte[] payload = concat(encodeFloat8Elements(1.5), new byte[trailing]);
                    long buf = Unsafe.malloc(payload.length, MemoryTag.NATIVE_DEFAULT);
                    try {
                        copyToNative(buf, payload);
                        view.clear();
                        view.addDimLen(1);
                        assertArrayViewError(
                                view,
                                buf,
                                buf + payload.length,
                                PGOids.PG_FLOAT8,
                                entry,
                                PGMessageProcessingException.class,
                                "unexpected array size [expected=12, actual=" + payload.length + ']'
                        );
                    } finally {
                        Unsafe.free(buf, payload.length, MemoryTag.NATIVE_DEFAULT);
                    }
                }

                long buf = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
                try {
                    // Inverted bounds (hi < lo)
                    view.clear();
                    view.addDimLen(1);
                    assertArrayViewError(
                            view,
                            buf + 8,
                            buf + 4,
                            PGOids.PG_FLOAT8,
                            entry,
                            PGMessageProcessingException.class,
                            "unexpected array size [expected=12, actual=-4]"
                    );

                    // Unsupported element OID
                    view.clear();
                    view.addDimLen(1);
                    assertArrayViewError(
                            view,
                            buf,
                            buf + 12,
                            PGOids.PG_INT4,
                            entry,
                            CairoException.class,
                            "unsupported array type"
                    );

                    // NULL element (-1) at index 1 in exact 16-byte buffer [1.5, NULL]
                    byte[] withNull = concat(encodeFloat8Elements(1.5), intBytes(-1));
                    copyToNative(buf, withNull);
                    view.clear();
                    view.addDimLen(2);
                    assertArrayViewError(
                            view,
                            buf,
                            buf + withNull.length,
                            PGOids.PG_FLOAT8,
                            entry,
                            CairoException.class,
                            "null elements are not supported in arrays"
                    );
                } finally {
                    Unsafe.free(buf, 16, MemoryTag.NATIVE_DEFAULT);
                }

                // Reuse the same view with a valid 2x2 array after failures
                byte[] valid = encodeFloat8Elements(1.25, -2.5, 0.0, 42.75);
                long validBuf = Unsafe.malloc(valid.length, MemoryTag.NATIVE_DEFAULT);
                try {
                    copyToNative(validBuf, valid);
                    view.clear();
                    view.addDimLen(2);
                    view.addDimLen(2);
                    view.setPtrAndCalculateStrides(validBuf, validBuf + valid.length, PGOids.PG_FLOAT8, entry);
                    Assert.assertEquals(4, view.length());
                    Assert.assertEquals(1.25, view.getDoubleAtAbsIndex(0), 0.0);
                    Assert.assertEquals(-2.5, view.getDoubleAtAbsIndex(1), 0.0);
                    Assert.assertEquals(0.0, view.getDoubleAtAbsIndex(2), 0.0);
                    Assert.assertEquals(42.75, view.getDoubleAtAbsIndex(3), 0.0);
                } finally {
                    Unsafe.free(validBuf, valid.length, MemoryTag.NATIVE_DEFAULT);
                }
            }
        });
    }

    @Test
    public void testFloat8ArrayNullElementsStillReportedClearly() throws Exception {
        assertWithPgServerExtendedBinaryOnly((_, _, _, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                // [NULL] -> 4 bytes (-1)
                assertBindError(
                        client,
                        RawPGClient.PG_OID_FLOAT8_ARRAY,
                        float8ArrayPayload(new int[]{1}, intBytes(-1)),
                        "null elements are not supported in arrays"
                );

                // [1.0, NULL] -> 16 bytes (not a multiple of 12)
                assertBindError(
                        client,
                        RawPGClient.PG_OID_FLOAT8_ARRAY,
                        float8ArrayPayload(new int[]{2}, concat(encodeFloat8Elements(1.0), intBytes(-1))),
                        "null elements are not supported in arrays"
                );

                // [NULL, 1.0] -> 16 bytes
                assertBindError(
                        client,
                        RawPGClient.PG_OID_FLOAT8_ARRAY,
                        float8ArrayPayload(new int[]{2}, concat(intBytes(-1), encodeFloat8Elements(1.0))),
                        "null elements are not supported in arrays"
                );

                // [1.0, NULL] + 1 trailing byte -> 17 bytes; still detects NULL without reading past hi
                assertBindError(
                        client,
                        RawPGClient.PG_OID_FLOAT8_ARRAY,
                        float8ArrayPayload(new int[]{2}, concat(encodeFloat8Elements(1.0), intBytes(-1), new byte[]{0x42})),
                        "null elements are not supported in arrays"
                );

                // Valid array still succeeds on the same connection
                client.sendParse("", "SELECT $1 AS arr", 1, 1, RawPGClient.PG_OID_FLOAT8_ARRAY);
                client.sendBinaryParams("", "", float8ArrayPayload(new int[]{2}, encodeFloat8Elements(1.5, -2.25)));
                client.execute("");
                client.sync();
                assertSingleValue(client.readRowsToReadyForQuery(), "{1.5,-2.25}");

                client.assertHealthy();
            }
        });
    }

    @Test
    public void testFloat8ArrayUnalignedPayloadsViaPgWire() throws Exception {
        assertWithPgServerExtendedBinaryOnly((_, _, _, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                // dim=[0] with 1, 2, 3 trailing bytes
                for (int trailing : new int[]{1, 2, 3}) {
                    assertBindError(
                            client,
                            RawPGClient.PG_OID_FLOAT8_ARRAY,
                            float8ArrayPayload(new int[]{0}, new byte[trailing]),
                            "unexpected array size [expected=0, actual=" + trailing + ']'
                    );
                }

                // dim=[1] with 1, 2, 3 bytes (shorter than 4-byte element length header)
                for (int len : new int[]{1, 2, 3}) {
                    assertBindError(
                            client,
                            RawPGClient.PG_OID_FLOAT8_ARRAY,
                            float8ArrayPayload(new int[]{1}, new byte[len]),
                            "unexpected array size [expected=12, actual=" + len + ']'
                    );
                }

                // dim=[1] with valid 4-byte element size (8) but truncated data (0 or 7 bytes)
                assertBindError(
                        client,
                        RawPGClient.PG_OID_FLOAT8_ARRAY,
                        float8ArrayPayload(new int[]{1}, intBytes(Double.BYTES)),
                        "unexpected array size [expected=12, actual=4]"
                );
                assertBindError(
                        client,
                        RawPGClient.PG_OID_FLOAT8_ARRAY,
                        float8ArrayPayload(new int[]{1}, concat(intBytes(Double.BYTES), new byte[7])),
                        "unexpected array size [expected=12, actual=11]"
                );

                // dim=[1] with 1 valid 12-byte element + 1, 2, 3 trailing bytes (13, 14, 15 bytes)
                for (int trailing : new int[]{1, 2, 3}) {
                    assertBindError(
                            client,
                            RawPGClient.PG_OID_FLOAT8_ARRAY,
                            float8ArrayPayload(new int[]{1}, concat(encodeFloat8Elements(3.14), new byte[trailing])),
                            "unexpected array size [expected=12, actual=" + (12 + trailing) + ']'
                    );
                }

                // dim=[2] with 1 valid 12-byte element + 1, 2, 3 trailing bytes (13, 14, 15 bytes)
                for (int trailing : new int[]{1, 2, 3}) {
                    assertBindError(
                            client,
                            RawPGClient.PG_OID_FLOAT8_ARRAY,
                            float8ArrayPayload(new int[]{2}, concat(encodeFloat8Elements(3.14), new byte[trailing])),
                            "unexpected array size [expected=24, actual=" + (12 + trailing) + ']'
                    );
                }

                // dim=[2] with 1 valid element + element header 8 + 2 bytes (18 bytes)
                assertBindError(
                        client,
                        RawPGClient.PG_OID_FLOAT8_ARRAY,
                        float8ArrayPayload(new int[]{2}, concat(encodeFloat8Elements(3.14), intBytes(Double.BYTES), new byte[2])),
                        "unexpected array size [expected=24, actual=18]"
                );

                // Unexpected element length (4 instead of 8)
                assertBindError(
                        client,
                        RawPGClient.PG_OID_FLOAT8_ARRAY,
                        float8ArrayPayload(new int[]{1}, concat(intBytes(Integer.BYTES), new byte[8])),
                        "unexpected array element size [expected=8, actual=4]"
                );

                // Valid array still succeeds on the same connection
                client.sendParse("", "SELECT $1 AS arr", 1, 1, RawPGClient.PG_OID_FLOAT8_ARRAY);
                client.sendBinaryParams("", "", float8ArrayPayload(new int[]{2, 1}, encodeFloat8Elements(7.0, -8.5)));
                client.execute("");
                client.sync();
                assertSingleValue(client.readRowsToReadyForQuery(), "{{7.0},{-8.5}}");

                client.assertHealthy();
            }
        });
    }

    @Test
    public void testGetUtf8StrSizeDirectBoundary() throws Exception {
        assertMemoryLeak(() -> {
            try (PGPipelineEntry entry = new PGPipelineEntry(engine)) {
                long buf = Unsafe.malloc(4, MemoryTag.NATIVE_DEFAULT);
                try {
                    Unsafe.putByte(buf, (byte) 'a');
                    Unsafe.putByte(buf + 1, (byte) 'b');
                    Unsafe.putByte(buf + 2, (byte) 'c');
                    Unsafe.putByte(buf + 3, (byte) 0);

                    Assert.assertEquals(buf + 3, PGConnectionContext.getUtf8StrSize(buf, buf + 4, "err", entry));
                    Assert.assertEquals(buf + 3, PGConnectionContext.getUtf8StrSize(buf + 3, buf + 4, "err", entry));

                    // x == limit, x > limit, and unterminated [buf, buf + 3) must not read past limit
                    assertUtf8StrSizeError(buf + 4, buf + 4, "empty range", entry);
                    assertUtf8StrSizeError(buf + 5, buf + 4, "inverted range", entry);
                    assertUtf8StrSizeError(buf, buf + 3, "unterminated", entry);

                    // Null pipeline entry path used by authenticator
                    try {
                        PGConnectionContext.getUtf8StrSize(buf + 4, buf + 4, "auth empty range", null);
                        Assert.fail("expected PGMessageProcessingException");
                    } catch (PGMessageProcessingException ignored) {
                    }
                } finally {
                    Unsafe.free(buf, 4, MemoryTag.NATIVE_DEFAULT);
                }
            }
        });
    }

    @Test
    public void testNumericMalformedBinaryPayloads() throws Exception {
        assertWithPgServerExtendedBinaryOnly((_, _, _, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                client.sendParse("s_num", "SELECT $1 AS d", 1, 1, RawPGClient.PG_OID_NUMERIC);
                client.sync();
                client.readRowsToReadyForQuery();

                // valueSize 0..7 (shorter than 8-byte PG numeric header) must not read OOB
                for (int valueSize = 0; valueSize < 4 * Short.BYTES; valueSize++) {
                    byte[] payload = new byte[valueSize];
                    if (valueSize >= 2) {
                        // Even with negative ndigits (-4), header-length guard fires first
                        payload[0] = (byte) 0xFF;
                        payload[1] = (byte) 0xFC;
                    }
                    assertStatementBindError(
                            client,
                            "s_num",
                            payload,
                            "malformed numeric header [valueSize=" + valueSize + ", variableIndex=0]"
                    );
                }

                // Negative ndigits with >= 8-byte payload
                for (short badNdigits : new short[]{-1, -4, Short.MIN_VALUE}) {
                    assertStatementBindError(
                            client,
                            "s_num",
                            numericPayload(badNdigits, (short) 0, NUMERIC_POS, (short) 0),
                            "invalid numeric ndigits [ndigits=" + badNdigits + ", variableIndex=0]"
                    );
                }

                // Length mismatch between ndigits and valueSize
                assertStatementBindError(
                        client,
                        "s_num",
                        numericPayload((short) 1, (short) 0, NUMERIC_POS, (short) 0),
                        "bad parameter value length [sizeRequired=10, sizeActual=8, variableIndex=0]"
                );
                assertStatementBindError(
                        client,
                        "s_num",
                        numericPayload((short) 0, (short) 0, NUMERIC_POS, (short) 0, (short) 123),
                        "bad parameter value length [sizeRequired=8, sizeActual=10, variableIndex=0]"
                );
                assertStatementBindError(
                        client,
                        "s_num",
                        concat(numericPayload((short) 2, (short) 0, NUMERIC_POS, (short) 0, (short) 1), new byte[]{0}),
                        "bad parameter value length [sizeRequired=12, sizeActual=11, variableIndex=0]"
                );

                // Invalid base-10000 digits (< 0 or >= 10000) must be rejected without AIOOBE or corruption
                for (short badDigit : new short[]{-1, -1000, Short.MIN_VALUE, 10_000, 10_001, Short.MAX_VALUE}) {
                    assertStatementBindError(
                            client,
                            "s_num",
                            numericPayload((short) 1, (short) 0, NUMERIC_POS, (short) 0, badDigit),
                            "invalid numeric digit [digit=" + badDigit + ", variableIndex=0]"
                    );
                }

                // Second digit invalid
                assertStatementBindError(
                        client,
                        "s_num",
                        numericPayload((short) 2, (short) 1, NUMERIC_POS, (short) 0, (short) 1234, (short) -1),
                        "invalid numeric digit [digit=-1, variableIndex=0]"
                );
                assertStatementBindError(
                        client,
                        "s_num",
                        numericPayload((short) 2, (short) 1, NUMERIC_POS, (short) 0, (short) 1234, (short) 10_000),
                        "invalid numeric digit [digit=10000, variableIndex=0]"
                );

                // Valid positive, negative, zero, and NaN (NULL) values still succeed on the same statement
                client.sendBinaryParams("", "s_num", numericPayload((short) 2, (short) 0, NUMERIC_POS, (short) 2, (short) 12, (short) 3400));
                client.execute("");
                client.sync();
                TestUtils.assertContains(client.readRowsToReadyForQuery().getQuick(0).getQuick(0), "12.34");

                client.sendBinaryParams("", "s_num", numericPayload((short) 1, (short) 0, NUMERIC_NEG, (short) 0, (short) 9999));
                client.execute("");
                client.sync();
                TestUtils.assertContains(client.readRowsToReadyForQuery().getQuick(0).getQuick(0), "-9999");

                client.sendBinaryParams("", "s_num", numericPayload((short) 0, (short) 0, NUMERIC_POS, (short) 0));
                client.execute("");
                client.sync();
                TestUtils.assertContains(client.readRowsToReadyForQuery().getQuick(0).getQuick(0), "0");

                client.sendBinaryParams("", "s_num", numericPayload((short) 0, (short) 0, NUMERIC_NAN, (short) 0));
                client.execute("");
                client.sync();
                assertSingleValue(client.readRowsToReadyForQuery(), null);

                client.closeStatement("s_num");
                client.sync();
                client.readRowsToReadyForQuery();

                client.assertHealthy();
            }
        });
    }

    @Test
    public void testNumericMaxPrecisionWeightBoundary() throws Exception {
        assertWithPgServerExtendedBinaryOnly((_, _, _, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                client.sendSimpleQuery("CREATE TABLE dec_tab (d DECIMAL(76, 0))");
                client.readRowsToReadyForQuery();

                // Pass 0 parameter OIDs so the compiler infers DECIMAL(76, 0) (scale=0) from dec_tab.d
                client.sendParse("s_ins", "INSERT INTO dec_tab VALUES ($1)", 0, 0, 0);
                client.sync();
                client.readRowsToReadyForQuery();

                // weight=19, scale=0 -> appliedWeight starts at 80; digit=1 puts multiplier=1 at weight=76 (77th digit).
                // Previously indexed POWERS_TEN_TABLE[76] and threw ArrayIndexOutOfBoundsException.
                assertStatementBindError(
                        client,
                        "s_ins",
                        numericPayload((short) 1, (short) 19, NUMERIC_POS, (short) 0, (short) 1),
                        "numeric is too big for a decimal [precisionRequired=77, precisionActual=76, variableIndex=0]"
                );

                // weight=-1, scale=0 -> appliedWeight=0 -> --appliedWeight < 0 -> scale overflow
                assertStatementBindError(
                        client,
                        "s_ins",
                        numericPayload((short) 1, (short) -1, NUMERIC_POS, (short) 0, (short) 1),
                        "numeric scale too big for a decimal"
                );

                // weight=18, scale=0 -> appliedWeight starts at 76; digit=9999 occupies weights 75..72 (valid 76-digit max)
                client.sendBinaryParams("", "s_ins", numericPayload((short) 1, (short) 18, NUMERIC_POS, (short) 0, (short) 9999));
                client.execute("");
                client.sync();
                client.readRowsToReadyForQuery();

                client.sendSimpleQuery("SELECT d FROM dec_tab");
                assertSingleValue(client.readRowsToReadyForQuery(), "9999" + "0".repeat(72));

                // Also test exact weight == 76 boundary when OID PG_NUMERIC is explicit (default DECIMAL(76, 38), scale=38):
                // weight=9, scale=38 -> appliedWeight starts at (9+1)*4 + 38 = 78; digit=100 puts multiplier=1 at weight=76.
                client.sendParse("s_sel", "SELECT $1 AS d", 1, 1, RawPGClient.PG_OID_NUMERIC);
                client.sync();
                client.readRowsToReadyForQuery();
                assertStatementBindError(
                        client,
                        "s_sel",
                        numericPayload((short) 1, (short) 9, NUMERIC_POS, (short) 0, (short) 100),
                        "numeric is too big for a decimal [precisionRequired=77, precisionActual=76, variableIndex=0]"
                );

                client.assertHealthy();
            }
        });
    }

    @Test
    public void testShortCancelRequestAndUnterminatedStartupRejected() throws Exception {
        assertWithPgServerExtendedBinaryOnly((_, _, _, port) -> {
            // CancelRequest is always 16 bytes (len + code + pid + secret); reject shorter and longer frames.
            for (int badLen : new int[]{8, 12, 15, 20}) {
                try (Socket s = connectRaw(port)) {
                    OutputStream out = s.getOutputStream();
                    ByteBuffer buf = ByteBuffer.allocate(badLen);
                    buf.putInt(badLen);
                    buf.putInt(INIT_CANCEL_REQUEST);
                    while (buf.hasRemaining()) {
                        buf.put((byte) 0);
                    }
                    out.write(buf.array());
                    out.flush();
                    assertSocketClosed(s.getInputStream());
                }
            }

            // StartupMessage with property name "a\0" and missing value at msgLimit
            try (Socket s = connectRaw(port)) {
                OutputStream out = s.getOutputStream();
                ByteBuffer buf = ByteBuffer.allocate(10);
                buf.putInt(10);
                buf.putInt(INIT_STARTUP_MESSAGE);
                buf.put((byte) 'a');
                buf.put((byte) 0);
                out.write(buf.array());
                out.flush();
                assertSocketClosed(s.getInputStream());
            }

            try (RawPGClient client = new RawPGClient(port)) {
                client.assertHealthy();
            }
        });
    }

    @Test
    public void testShortMessageLengthDisconnectsCleanly() throws Exception {
        assertWithPgServerExtendedBinaryOnly((_, _, _, port) -> {
            char[] messageTypes = {'P', 'B', 'D', 'E', 'Q', 'C', 'S', 'H'};
            int[] invalidLengths = {Integer.MIN_VALUE, -1, 0, 1, 2, 3};
            for (int badLen : invalidLengths) {
                for (char type : messageTypes) {
                    try (RawPGClient client = new RawPGClient(port, 4 * 1024 * 1024, 5_000)) {
                        client.sendRawFrame(type, badLen);
                        client.assertDisconnected();
                    }
                }
            }

            // Message length exceeding recvBufferSize - 1 also disconnects immediately without hanging
            try (RawPGClient client = new RawPGClient(port, 4 * 1024 * 1024, 5_000)) {
                client.sendRawFrame('Q', Integer.MAX_VALUE);
                client.assertDisconnected();
            }
            try (RawPGClient client = new RawPGClient(port, 4 * 1024 * 1024, 5_000)) {
                client.sendRawFrame('P', recvBufferSize);
                client.assertDisconnected();
            }

            try (RawPGClient client = new RawPGClient(port)) {
                client.assertHealthy();
            }
        });
    }

    @Test
    public void testZeroPayloadLength4MessagesRejectedWithoutOob() throws Exception {
        assertWithPgServerExtendedBinaryOnly((_, _, _, port) -> {
            try (RawPGClient client = new RawPGClient(port)) {
                assertRawFrameError(client, 'C', 4, "malformed close message");
                assertRawFrameError(client, 'D', 4, "malformed describe message");
                assertRawFrameError(client, 'P', 4, "bad prepared statement name length (parse)");
                assertRawFrameError(client, 'B', 4, "bad portal name length (bind)");
                assertRawFrameError(client, 'E', 4, "bad portal name length (execute)");

                // Simple Query sends ReadyForQuery itself without a Sync.
                client.sendRawFrame('Q', 4);
                TestUtils.assertContains(client.readErrorToReadyForQuery(), "bad query text length");

                client.assertHealthy();
            }
        });
    }

    private static void assertArrayViewError(
            PGNonNullBinaryArrayView view,
            long lo,
            long hi,
            int pgOidType,
            PGPipelineEntry entry,
            Class<? extends Throwable> expectedType,
            String expectedError
    ) {
        try {
            view.setPtrAndCalculateStrides(lo, hi, pgOidType, entry);
            Assert.fail("expected " + expectedType.getSimpleName());
        } catch (PGMessageProcessingException | CairoException e) {
            Assert.assertTrue("unexpected exception type: " + e.getClass().getName(), expectedType.isInstance(e));
            TestUtils.assertContains(((FlyweightMessageContainer) e).getFlyweightMessage(), expectedError);
            Assert.assertEquals(ColumnType.UNDEFINED, view.getType());
            Assert.assertEquals(1, view.length());
        }
    }

    private static void assertBindError(RawPGClient client, int paramOid, byte[] payload, String expectedError) throws IOException {
        client.sendParse("", "SELECT $1 AS val", 1, 1, paramOid);
        client.sendBinaryParams("", "", payload);
        client.execute("");
        client.sync();
        TestUtils.assertContains(client.readErrorToReadyForQuery(), expectedError);
    }

    private static void assertRawFrameError(
            RawPGClient client,
            char type,
            int declaredLen,
            String expectedError,
            byte... body
    ) throws IOException {
        client.sendRawFrame(type, declaredLen, body);
        client.sync();
        TestUtils.assertContains(client.readErrorToReadyForQuery(), expectedError);
    }

    private static void assertSingleValue(ObjList<ObjList<String>> rows, String expected) {
        Assert.assertEquals(1, rows.size());
        Assert.assertEquals(1, rows.getQuick(0).size());
        Assert.assertEquals(expected, rows.getQuick(0).getQuick(0));
    }

    private static void assertSocketClosed(InputStream in) {
        try {
            int b = in.read();
            Assert.assertEquals("expected server to close connection, but read byte " + b, -1, b);
        } catch (IOException ignored) {
            // Connection reset / broken pipe confirms disconnect
        }
    }

    private static void assertStatementBindError(RawPGClient client, String statement, byte[] payload, String expectedError) throws IOException {
        client.sendBinaryParams("", statement, payload);
        client.execute("");
        client.sync();
        TestUtils.assertContains(client.readErrorToReadyForQuery(), expectedError);
    }

    private static void assertUtf8StrSizeError(long x, long limit, String expectedError, PGPipelineEntry entry) {
        entry.close();
        try {
            PGConnectionContext.getUtf8StrSize(x, limit, expectedError, entry);
            Assert.fail("expected PGMessageProcessingException");
        } catch (PGMessageProcessingException e) {
            Assert.assertTrue(entry.isError());
            TestUtils.assertContains(entry.getErrorMessageSink(), expectedError);
        }
    }

    private static byte[] concat(byte[]... parts) {
        int total = 0;
        for (byte[] p : parts) {
            total += p.length;
        }
        byte[] out = new byte[total];
        int pos = 0;
        for (byte[] p : parts) {
            System.arraycopy(p, 0, out, pos, p.length);
            pos += p.length;
        }
        return out;
    }

    private static Socket connectRaw(int port) throws IOException {
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress("127.0.0.1", port), 5_000);
            socket.setSoTimeout(5_000);
            return socket;
        } catch (Throwable t) {
            socket.close();
            throw t;
        }
    }

    private static void copyToNative(long addr, byte[] bytes) {
        for (int i = 0; i < bytes.length; i++) {
            Unsafe.putByte(addr + i, bytes[i]);
        }
    }

    private static byte[] encodeFloat8Elements(double... values) {
        ByteBuffer bb = ByteBuffer.allocate(values.length * (Integer.BYTES + Double.BYTES));
        for (double v : values) {
            bb.putInt(Double.BYTES);
            bb.putDouble(v);
        }
        return bb.array();
    }

    private static byte[] float8ArrayPayload(int[] dims, byte[] elementBytes) {
        int headerSize = 3 * Integer.BYTES + dims.length * 2 * Integer.BYTES;
        ByteBuffer bb = ByteBuffer.allocate(headerSize + elementBytes.length);
        bb.putInt(dims.length);
        bb.putInt(0); // hasNull flag
        bb.putInt(RawPGClient.PG_OID_FLOAT8);
        for (int dim : dims) {
            bb.putInt(dim);
            bb.putInt(1); // lower bound
        }
        bb.put(elementBytes);
        return bb.array();
    }

    private static byte[] intBytes(int v) {
        return ByteBuffer.allocate(Integer.BYTES).putInt(v).array();
    }

    private static byte[] numericPayload(short ndigits, short weight, short sign, short dscale, short... digits) {
        ByteBuffer bb = ByteBuffer.allocate((4 + digits.length) * Short.BYTES);
        bb.putShort(ndigits);
        bb.putShort(weight);
        bb.putShort(sign);
        bb.putShort(dscale);
        for (short d : digits) {
            bb.putShort(d);
        }
        return bb.array();
    }
}
