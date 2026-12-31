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

package io.questdb.test.std.json;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.log.LogFactory;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.bytes.NativeByteSink;
import io.questdb.std.json.SimdJsonError;
import io.questdb.std.json.SimdJsonNumberType;
import io.questdb.std.json.SimdJsonParser;
import io.questdb.std.json.SimdJsonResult;
import io.questdb.std.json.SimdJsonType;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.GcUtf8String;
import io.questdb.test.tools.LimitedMemoryTracker;
import io.questdb.test.tools.TestUtils;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

public class SimdJsonParserTest {
    private static final GcUtf8String ELEM_0_POINTER = new GcUtf8String("/0");
    private static final GcUtf8String ROOT_POINTER = new GcUtf8String("");
    // N.B.: Compare these scenarios with those from `JsonExtractCastScenariosTest`.
    // These tests are run twice:
    //   * (1) Once as-is (to check that scalars are extracted correctly).
    //       * E.g. Scenario "null" would call `parser.queryPointerLong("null", "", result)`.
    //       * Note that in this case, the extraction json path is to extract the root of the document.
    //   * (2) - Once with the `json` field string wrapped inside a list.
    //       * E.g. Scenario "null" would call `parser.queryPointerLong("[null]", "[0]", result)`.
    //       * Note that in this case, the extraction json path is to extract the first element of the list.
    private static final Scenario[] SCENARIOS = new Scenario[]{
            new Scenario(
                    "null",
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NULL,
                            SimdJsonNumberType.UNSET,
                            false
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NULL,
                            SimdJsonNumberType.UNSET,
                            (short) 0
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NULL,
                            SimdJsonNumberType.UNSET,
                            Integer.MIN_VALUE
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NULL,
                            SimdJsonNumberType.UNSET,
                            Long.MIN_VALUE
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NULL,
                            SimdJsonNumberType.UNSET,
                            Double.NaN
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NULL,
                            SimdJsonNumberType.UNSET,
                            ""
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NULL,
                            SimdJsonNumberType.UNSET,
                            0L,
                            ""
                    )
            ),
            new Scenario(
                    "true",
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.BOOLEAN,
                            SimdJsonNumberType.UNSET,
                            true
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.BOOLEAN,
                            SimdJsonNumberType.UNSET,
                            (short) 1
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.BOOLEAN,
                            SimdJsonNumberType.UNSET,
                            1
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.BOOLEAN,
                            SimdJsonNumberType.UNSET,
                            1L
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.BOOLEAN,
                            SimdJsonNumberType.UNSET,
                            1.0
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.BOOLEAN,
                            SimdJsonNumberType.UNSET,
                            "true"
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.BOOLEAN,
                            SimdJsonNumberType.UNSET,
                            1L,
                            ""
                    )
            ),
            new Scenario(
                    "false",
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.BOOLEAN,
                            SimdJsonNumberType.UNSET,
                            false
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.BOOLEAN,
                            SimdJsonNumberType.UNSET,
                            (short) 0
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.BOOLEAN,
                            SimdJsonNumberType.UNSET,
                            0
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.BOOLEAN,
                            SimdJsonNumberType.UNSET,
                            0L
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.BOOLEAN,
                            SimdJsonNumberType.UNSET,
                            0.0
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.BOOLEAN,
                            SimdJsonNumberType.UNSET,
                            "false"
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.BOOLEAN,
                            SimdJsonNumberType.UNSET,
                            0L,
                            ""
                    )
            ),
            new Scenario(
                    "1",
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            false
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            (short) 1
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            1
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            1L
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            1.0
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            "1"
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            1L,
                            ""
                    )
            ),
            new Scenario(
                    "0",
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            false
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            (short) 0
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            0
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            0L
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            0.0
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            "0"
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            0L,
                            ""
                    )
            ),
            new Scenario(
                    "-1",
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            false
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            (short) -1
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            -1
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            -1L
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            -1.0
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            "-1"
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            -1L,
                            ""
                    )
            ),
            new Scenario(
                    "\"  abc  \"",
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.STRING,
                            SimdJsonNumberType.UNSET,
                            false
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.STRING,
                            SimdJsonNumberType.UNSET,
                            (short) 0
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.STRING,
                            SimdJsonNumberType.UNSET,
                            Integer.MIN_VALUE
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.STRING,
                            SimdJsonNumberType.UNSET,
                            Long.MIN_VALUE
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.STRING,
                            SimdJsonNumberType.UNSET,
                            Double.NaN
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.STRING,
                            SimdJsonNumberType.UNSET,
                            "  abc  "
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.STRING,
                            SimdJsonNumberType.UNSET,
                            0L,
                            "  abc  "
                    )
            ),
            new Scenario(  // N.B.: We report success even when rounding numbers.
                    "1.25",
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            false
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            (short) 1
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            1
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            1L
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            1.25
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            "1.25"
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            Double.doubleToLongBits(1.25),
                            ""
                    )
            ),
            new Scenario(  // One past the max value for `short`.
                    "32768",
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            false
                    ),
                    new Value<>(
                            SimdJsonError.NUMBER_OUT_OF_RANGE,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            (short) 0
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            32768
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            32768L
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            32768.0
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            "32768"
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            32768L,
                            ""
                    )
            ),
            new Scenario(  // One past the numeric range of `int`
                    "2147483648",
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            false
                    ),
                    new Value<>(
                            SimdJsonError.NUMBER_OUT_OF_RANGE,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            (short) 0
                    ),
                    new Value<>(
                            SimdJsonError.NUMBER_OUT_OF_RANGE,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            Integer.MIN_VALUE
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            2147483648L
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            2147483648.0
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            "2147483648"
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            2147483648L,
                            ""
                    )
            ),
            new Scenario(  // Two past last the range of long
                    "9223372036854775809",
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            false
                    ),
                    new Value<>(
                            SimdJsonError.NUMBER_OUT_OF_RANGE,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            (short) 0
                    ),
                    new Value<>(
                            SimdJsonError.NUMBER_OUT_OF_RANGE,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.SIGNED_INTEGER,
                            Integer.MIN_VALUE
                    ),
                    new Value<>(
                            SimdJsonError.NUMBER_OUT_OF_RANGE,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.UNSIGNED_INTEGER,
                            Long.MIN_VALUE
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            9223372036854775809.0
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.UNSIGNED_INTEGER,
                            "9223372036854775809"
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.UNSIGNED_INTEGER,
                            -9223372036854775807L,
                            ""
                    )
            ),
            new Scenario(  // Outside the u64 range, completely.
                    "10000000000000000000000000000000000000000",
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.BIG_INTEGER,
                            false
                    ),
                    new Value<>(
                            SimdJsonError.NUMBER_OUT_OF_RANGE,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.BIG_INTEGER,
                            (short) 0
                    ),
                    new Value<>(
                            SimdJsonError.NUMBER_OUT_OF_RANGE,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.BIG_INTEGER,
                            Integer.MIN_VALUE
                    ),
                    new Value<>(
                            SimdJsonError.NUMBER_OUT_OF_RANGE,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.BIG_INTEGER,
                            Long.MIN_VALUE
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.BIG_INTEGER,
                            1.0E40
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.BIG_INTEGER,
                            "10000000000000000000000000000000000000000"
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.BIG_INTEGER,
                            0L,
                            "10000000000000000000000000000000000000000"
                    )
            ),
            new Scenario(  // A floating point number that is too large for anything else.
                    "1e308",
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            false
                    ),
                    new Value<>(
                            SimdJsonError.NUMBER_OUT_OF_RANGE,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            (short) 0
                    ),
                    new Value<>(
                            SimdJsonError.NUMBER_OUT_OF_RANGE,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            Integer.MIN_VALUE
                    ),
                    new Value<>(
                            SimdJsonError.NUMBER_OUT_OF_RANGE,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            Long.MIN_VALUE
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            1e308
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            "1e308"
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.NUMBER,
                            SimdJsonNumberType.FLOATING_POINT_NUMBER,
                            Double.doubleToLongBits(1e308),
                            ""
                    )
            ),
            new Scenario(  // An object
                    "{\"a\": 1}",
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.OBJECT,
                            SimdJsonNumberType.UNSET,
                            false
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.OBJECT,
                            SimdJsonNumberType.UNSET,
                            (short) 0
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.OBJECT,
                            SimdJsonNumberType.UNSET,
                            Integer.MIN_VALUE
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.OBJECT,
                            SimdJsonNumberType.UNSET,
                            Long.MIN_VALUE
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.OBJECT,
                            SimdJsonNumberType.UNSET,
                            Double.NaN
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.OBJECT,
                            SimdJsonNumberType.UNSET,
                            "{\"a\": 1}"
                    ),
                    new Value<>(
                            SimdJsonError.SUCCESS,
                            SimdJsonType.OBJECT,
                            SimdJsonNumberType.UNSET,
                            0L,
                            "{\"a\": 1}"
                    )
            )
    };
    private static final SimdJsonResult result = new SimdJsonResult();
    private static final String testUnicodeChars = "ðãµ¶Āڜ💩🦞";
    private static final String description = (
            "Hello, I'm John. I live in New York. I have a dog named Max and a cat named Whiskers. " +
                    "This is a purposely long description so that it can stress the `maxLen` logic during " +
                    "string handling. For good measure it also includes a few funky unicode characters: " +
                    testUnicodeChars);
    public static final String jsonStr = "{\n" +
            "  \"name\": \"John\",\n" +
            "  \"age\": 30,\n" +
            "  \"city\": \"New York\",\n" +
            "  \"hasChildren\": false,\n" +
            "  \"hasPets\": true,\n" +
            "  \"height\": 5.6,\n" +
            "  \"nothing\": null,\n" +
            "  \"u64_val\": 18446744073709551614,\n" +
            "  \"bignum\": 12345678901234567890123456789012345678901234567890,\n" +
            "  \"pets\": [\n" +
            "    {\"name\": \"Max\", \"species\": \"Dog\"},\n" +
            "    {\"name\": \"Whiskers\", \"species\": \"Cat\", \"scratches\": true}\n" +
            "  ],\n" +
            "  \"description\": \"" + description + "\"\n" +
            "}";
    private static DirectUtf8Sink json;
    private static SimdJsonParser parser;

    @BeforeClass
    public static void setUp() {
        json = new DirectUtf8Sink(jsonStr.getBytes(StandardCharsets.UTF_8).length + SimdJsonParser.SIMDJSON_PADDING);
        json.put(jsonStr);
        parser = new SimdJsonParser();
    }

    @AfterClass
    public static void tearDown() {
        json.close();
        parser.close();
    }

    @Test
    public void testBooleanAbsent() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final boolean res = parser.queryPointerBoolean(json, path2Pointer(".nonexistent"), result);
            Assert.assertFalse(res);
            Assert.assertEquals(SimdJsonType.UNSET, result.getType());
        });
    }

    @Test
    public void testBooleanNull() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final boolean res = parser.queryPointerBoolean(json, path2Pointer(".nothing"), result);
            Assert.assertFalse(res);
            Assert.assertEquals(SimdJsonError.SUCCESS, result.getError());
            Assert.assertEquals(SimdJsonType.NULL, result.getType());
        });
    }

    @Test
    public void testBundledNativeLibrariesExportMangledStackArgSymbols() throws IOException {
        // Every SimdJsonParser native method that passes arguments on the AArch64 stack must bind
        // through a JNI long-mangled symbol (encoded parameter signature) with no short-name alias.
        // Without this, a stale binary whose C++ parameters differ (e.g. jint vs jlong) binds by
        // short name and silently shifts stack slots on Darwin AAPCS64 while still passing on Linux.
        final ObjList<Method> stackArgNatives = new ObjList<>();
        for (Method method : SimdJsonParser.class.getDeclaredMethods()) {
            if (Modifier.isNative(method.getModifiers()) && hasStackArguments(method)) {
                stackArgNatives.add(method);
            }
        }
        Assert.assertTrue("Expected at least 9 stack-argument natives", stackArgNatives.size() >= 9);

        final String devLibExt;
        if (Os.isOSX()) {
            devLibExt = ".dylib";
        } else if (Os.isWindows()) {
            devLibExt = ".dll";
        } else {
            devLibExt = ".so";
        }
        final String devLibPath = "/io/questdb/bin-local/libquestdb" + devLibExt;
        try (InputStream devStream = Os.class.getResourceAsStream(devLibPath)) {
            if (devStream != null) {
                assertLibraryExportsMangledStackArgSymbols(devLibPath, devStream.readAllBytes(), Os.isOSX(), stackArgNatives);
                return;
            }
        }

        final String[] bundledLibs = {
                "/io/questdb/bin/darwin-aarch64/libquestdb.dylib",
                "/io/questdb/bin/linux-aarch64/libquestdb.so",
                "/io/questdb/bin/linux-x86-64/libquestdb.so",
                "/io/questdb/bin/windows-x86-64/libquestdb.dll"
        };
        for (String libPath : bundledLibs) {
            try (InputStream is = Os.class.getResourceAsStream(libPath)) {
                Assert.assertNotNull("Missing bundled native library resource: " + libPath, is);
                assertLibraryExportsMangledStackArgSymbols(libPath, is.readAllBytes(), libPath.endsWith(".dylib"), stackArgNatives);
            }
        }
    }

    @Test
    public void testConstructDestruct() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            SimdJsonParser parser = new SimdJsonParser();
            parser.close();
        });
    }

    @Test
    public void testConvertPathToPointer() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (DirectUtf8Sink dest = new DirectUtf8Sink(100)) {
                SimdJsonParser.convertJsonPathToPointer(new GcUtf8String(""), dest);
                Assert.assertEquals("", dest.toString());
            }
        });

        TestUtils.assertMemoryLeak(() -> {
            try (DirectUtf8Sink dest = new DirectUtf8Sink(100)) {
                SimdJsonParser.convertJsonPathToPointer(new GcUtf8String("$"), dest);
                Assert.assertEquals("", dest.toString());
            }
        });

        TestUtils.assertMemoryLeak(() -> {
            try (DirectUtf8Sink dest = new DirectUtf8Sink(100)) {
                SimdJsonParser.convertJsonPathToPointer(new GcUtf8String(".name[0]"), dest);
                Assert.assertEquals("/name/0", dest.toString());
            }
        });

        TestUtils.assertMemoryLeak(() -> {
            try (DirectUtf8Sink dest = new DirectUtf8Sink(100)) {
                SimdJsonParser.convertJsonPathToPointer(new GcUtf8String("$.name[0]"), dest);
                Assert.assertEquals("/name/0", dest.toString());
            }
        });
    }

    @Test
    public void testDoubleAbsent() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final double res = parser.queryPointerDouble(json, path2Pointer(".nonexistent"), result);
            Assert.assertTrue(Double.isNaN(res));
            Assert.assertEquals(SimdJsonType.UNSET, result.getType());
        });
    }

    @Test
    public void testDoubleNull() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final double res = parser.queryPointerDouble(json, path2Pointer(".nothing"), result);
            Assert.assertTrue(Double.isNaN(res));
            Assert.assertEquals(SimdJsonType.NULL, result.getType());
        });
    }

    @Test
    public void testInvalidPath() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (DirectUtf8Sink dest = new DirectUtf8Sink(100)) {
                parser.queryPointerUtf8(json, path2Pointer("£$£%£%invalid path!!"), result, dest, 100);
                Assert.assertEquals(SimdJsonError.INVALID_JSON_POINTER, result.getError());
                Assert.assertEquals(SimdJsonType.UNSET, result.getType());
            }
        });
    }

    @Test
    public void testLongAbsent() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long res = parser.queryPointerLong(json, path2Pointer(".nonexistent"), result);
            Assert.assertEquals(Long.MIN_VALUE, res);
            Assert.assertEquals(SimdJsonType.UNSET, result.getType());
        });
    }

    @Test
    public void testLongNull() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long res = parser.queryPointerLong(json, path2Pointer(".nothing"), result);
            Assert.assertEquals(Long.MIN_VALUE, res);
            Assert.assertEquals(SimdJsonType.NULL, result.getType());
        });
    }

    @Test
    public void testNativeArgumentsFitCompiledWrapper() {
        // On macOS/aarch64, HotSpot builds no compiled wrapper for a native method that passes an argument
        // narrower than 64 bits on the stack: c_calling_convention_priv() in sharedRuntime_aarch64.cpp gives up
        // on such an argument, and every call of the method then goes through the interpreter, several times
        // slower than the parse of a small document. The C function takes JNIEnv and the class first, and eight
        // registers take the first eight integer and pointer arguments, so every Java argument after the sixth
        // has to be a long or a reference. JSON UNNEST and json_extract() call these natives once per row.
        int stackArgumentCount = 0;
        for (Method method : SimdJsonParser.class.getDeclaredMethods()) {
            if (!Modifier.isNative(method.getModifiers())) {
                continue;
            }
            // JNIEnv, and the class or the instance
            int integerRegisterCount = 2;
            int floatRegisterCount = 0;
            final Class<?>[] parameterTypes = method.getParameterTypes();
            for (int i = 0, n = parameterTypes.length; i < n; i++) {
                final Class<?> type = parameterTypes[i];
                final boolean isOnStack;
                final boolean isWide;
                if (type == float.class || type == double.class) {
                    isOnStack = floatRegisterCount++ >= 8;
                    isWide = type == double.class;
                } else {
                    isOnStack = integerRegisterCount++ >= 8;
                    isWide = type == long.class || !type.isPrimitive();
                }
                if (isOnStack) {
                    stackArgumentCount++;
                    Assert.assertTrue(
                            method.getName() + " passes argument " + i + ", a " + type.getName() + ", on the stack",
                            isWide
                    );
                }
            }
        }
        // queryAndExtractArray0() and extractAllArrayElements0() pass five arguments each on the stack
        Assert.assertTrue(stackArgumentCount >= 10);
    }

    @Test
    public void testParserCloseIfOversized() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long openBefore = SimdJsonParser.getOpenCount();
            final long totalBefore = SimdJsonParser.getTotalOpenCount();
            final String smallDoc = "{\"a\":42}";
            final long smallNeeded = 5L * smallDoc.length() + SimdJsonParser.SIMDJSON_PADDING;
            final String largeDoc = "{\"a\":99,\"pad\":\"" + "x".repeat(2048) + "\"}";
            final long largeNeeded = 5L * largeDoc.length() + SimdJsonParser.SIMDJSON_PADDING;

            final GcUtf8String ptrA = path2Pointer(".a");
            try (
                    LimitedMemoryTracker tracker = new LimitedMemoryTracker(largeNeeded + 1024);
                    SimdJsonParser p = new SimdJsonParser(true);
                    SimdJsonResult r = new SimdJsonResult(false);
                    DirectUtf8Sink smallSink = new DirectUtf8Sink(smallDoc.length() + SimdJsonParser.SIMDJSON_PADDING);
                    DirectUtf8Sink largeSink = new DirectUtf8Sink(largeDoc.length() + SimdJsonParser.SIMDJSON_PADDING)
            ) {
                smallSink.put(smallDoc);
                largeSink.put(largeDoc);
                p.setMemoryTracker(tracker);

                // Never-opened parser stays closed (even for negative maxBytes); freshly reopened empty
                // parser (capacityBytes == 0) stays open at maxBytes == 0 and closes at maxBytes == -1.
                Assert.assertFalse(p.closeIfOversized(0));
                Assert.assertFalse(p.closeIfOversized(-1L));
                Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());

                p.reopen();
                Assert.assertEquals(openBefore + 1, SimdJsonParser.getOpenCount());
                Assert.assertFalse(p.closeIfOversized(0));
                Assert.assertEquals(openBefore + 1, SimdJsonParser.getOpenCount());
                Assert.assertTrue(p.closeIfOversized(-1L));
                Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());
                Assert.assertFalse(p.closeIfOversized(-1L));

                p.reopen();
                Assert.assertEquals(openBefore + 1, SimdJsonParser.getOpenCount());

                // Parse small doc: exact capacity boundary keeps parser warm without reopening.
                Assert.assertEquals(42, p.queryPointerLong(smallSink, ptrA, r));
                Assert.assertEquals(SimdJsonError.SUCCESS, r.getError());
                Assert.assertEquals(smallNeeded, tracker.getUsed());
                Assert.assertFalse(p.closeIfOversized(smallNeeded));
                Assert.assertEquals(openBefore + 1, SimdJsonParser.getOpenCount());
                Assert.assertEquals(smallNeeded, tracker.getUsed());
                Assert.assertEquals(42, p.queryPointerLong(smallSink, ptrA, r));
                Assert.assertEquals(totalBefore + 2, SimdJsonParser.getTotalOpenCount());

                // OOM on a larger doc leaves capacityBytes at smallNeeded so the parser stays warm.
                tracker.setLimit(smallNeeded + 16);
                try {
                    p.queryPointerLong(largeSink, ptrA, r);
                    Assert.fail("expected query memory limit exceeded");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                }
                Assert.assertFalse(p.closeIfOversized(smallNeeded));
                Assert.assertEquals(openBefore + 1, SimdJsonParser.getOpenCount());

                // Grow parser to largeDoc, parse a smaller doc afterward to verify capacityBytes keeps
                // the high-water mark instead of shrinking, then deflate when capacity exceeds threshold.
                tracker.setLimit(largeNeeded + 1024);
                Assert.assertEquals(99, p.queryPointerLong(largeSink, ptrA, r));
                Assert.assertEquals(SimdJsonError.SUCCESS, r.getError());
                Assert.assertEquals(largeNeeded, tracker.getUsed());
                Assert.assertEquals(42, p.queryPointerLong(smallSink, ptrA, r));
                Assert.assertEquals(SimdJsonError.SUCCESS, r.getError());
                Assert.assertEquals(largeNeeded, tracker.getUsed());
                Assert.assertFalse(p.closeIfOversized(largeNeeded));
                Assert.assertTrue(p.closeIfOversized(largeNeeded - 1));
                Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());
                Assert.assertEquals(0, tracker.getUsed());
                Assert.assertFalse(p.closeIfOversized(0));
                Assert.assertFalse(p.closeIfOversized(-1L));

                // Subsequent small parse lazily reopens and charges only smallNeeded to the same tracker.
                Assert.assertEquals(42, p.queryPointerLong(smallSink, ptrA, r));
                Assert.assertEquals(SimdJsonError.SUCCESS, r.getError());
                Assert.assertEquals(openBefore + 1, SimdJsonParser.getOpenCount());
                Assert.assertEquals(totalBefore + 3, SimdJsonParser.getTotalOpenCount());
                Assert.assertEquals(smallNeeded, tracker.getUsed());
                // Capacity was reset on close(), so the reopened small parser stays warm below largeNeeded.
                Assert.assertFalse(p.closeIfOversized(largeNeeded - 1));
                Assert.assertEquals(openBefore + 1, SimdJsonParser.getOpenCount());

                p.close();
                p.setMemoryTracker(null);
            }

            // Untracked parser (memoryTracker == null) still tracks capacityBytes and closes when oversized.
            try (
                    SimdJsonParser untracked = new SimdJsonParser(true);
                    SimdJsonResult r = new SimdJsonResult(false);
                    DirectUtf8Sink largeSink = new DirectUtf8Sink(largeDoc.length() + SimdJsonParser.SIMDJSON_PADDING);
                    DirectUtf8Sink smallSink = new DirectUtf8Sink(smallDoc.length() + SimdJsonParser.SIMDJSON_PADDING)
            ) {
                largeSink.put(largeDoc);
                smallSink.put(smallDoc);
                Assert.assertEquals(99, untracked.queryPointerLong(largeSink, ptrA, r));
                Assert.assertEquals(openBefore + 1, SimdJsonParser.getOpenCount());
                // Parsing a tiny doc after a large doc must preserve the high-water mark for untracked parsers too.
                Assert.assertEquals(42, untracked.queryPointerLong(smallSink, ptrA, r));
                Assert.assertFalse(untracked.closeIfOversized(largeNeeded));
                Assert.assertTrue(untracked.closeIfOversized(largeNeeded - 1));
                Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());
                Assert.assertFalse(untracked.closeIfOversized(0));
                Assert.assertEquals(42, untracked.queryPointerLong(smallSink, ptrA, r));
                Assert.assertEquals(openBefore + 1, SimdJsonParser.getOpenCount());
                Assert.assertFalse(untracked.closeIfOversized(largeNeeded - 1));
                Assert.assertEquals(openBefore + 1, SimdJsonParser.getOpenCount());
            }
            Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());
        });
    }

    @Test
    public void testParserKeepClosedReopenAndClose() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long openBefore = SimdJsonParser.getOpenCount();
            final long totalBefore = SimdJsonParser.getTotalOpenCount();
            try (SimdJsonParser p = new SimdJsonParser(true);
                 SimdJsonResult r = new SimdJsonResult(false)) {
                Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());
                Assert.assertEquals(totalBefore, SimdJsonParser.getTotalOpenCount());

                // Closing an already closed parser is a no-op.
                p.close();
                Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());
                Assert.assertEquals(totalBefore, SimdJsonParser.getTotalOpenCount());

                // reopen() allocates once and is idempotent.
                p.reopen();
                Assert.assertEquals(openBefore + 1, SimdJsonParser.getOpenCount());
                Assert.assertEquals(totalBefore + 1, SimdJsonParser.getTotalOpenCount());
                p.reopen();
                Assert.assertEquals(openBefore + 1, SimdJsonParser.getOpenCount());
                Assert.assertEquals(totalBefore + 1, SimdJsonParser.getTotalOpenCount());

                Assert.assertEquals(30, p.queryPointerLong(json, path2Pointer(".age"), r));
                Assert.assertEquals(SimdJsonError.SUCCESS, r.getError());

                // close() releases back to openBefore and is idempotent; reopening works again.
                p.close();
                Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());
                Assert.assertEquals(totalBefore + 1, SimdJsonParser.getTotalOpenCount());
                p.close();
                Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());

                p.reopen();
                Assert.assertEquals(openBefore + 1, SimdJsonParser.getOpenCount());
                Assert.assertEquals(totalBefore + 2, SimdJsonParser.getTotalOpenCount());
                Assert.assertEquals(30, p.queryPointerLong(json, path2Pointer(".age"), r));
                Assert.assertEquals(SimdJsonError.SUCCESS, r.getError());
            }
            Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());
            Assert.assertEquals(totalBefore + 2, SimdJsonParser.getTotalOpenCount());
        });
    }

    @Test
    public void testQueryAndExtractArrayAndFallback() throws Exception {
        // Exercises queryAndExtractArray(), extractAllArrayElements(), and countArrayElements()
        // directly across non-zero values, JSON null, missing fields, overflow truncation,
        // capacity-too-small fallback, and scalar arrays.
        final int descSize = 32;
        final int resultSize = 24;
        final int colCount = 2;
        final String objectArrayJson = "[{\"a\":42,\"s\":\"hello\"},{\"a\":null},{\"a\":-7,\"s\":\"longer_than_8_bytes\"}]";
        final String scalarArrayJson = "[10,null,-5]";

        TestUtils.assertMemoryLeak(() -> {
            try (
                    DirectUtf8Sink jsonSink = new DirectUtf8Sink(objectArrayJson.length() + SimdJsonParser.SIMDJSON_PADDING);
                    DirectUtf8Sink nameA = new DirectUtf8Sink(4);
                    DirectUtf8Sink nameS = new DirectUtf8Sink(4);
                    DirectUtf8Sink stringBuf = new DirectUtf8Sink(64)
            ) {
                jsonSink.put(objectArrayJson);
                Assert.assertEquals(3, parser.countArrayElements(jsonSink, result));

                nameA.put("a");
                nameS.put("s");

                final long descsPtr = Unsafe.calloc((long) colCount * descSize, MemoryTag.NATIVE_DEFAULT);
                long resultsSize = 4L * colCount * resultSize;
                long resultsPtr = Unsafe.calloc(resultsSize, MemoryTag.NATIVE_DEFAULT);
                try {
                    // Column 0: INT "a"
                    Unsafe.putLong(descsPtr, nameA.ptr());
                    Unsafe.putLong(descsPtr + 8, nameA.size());
                    Unsafe.putInt(descsPtr + 16, ColumnType.INT);
                    Unsafe.putInt(descsPtr + 20, 8);
                    Unsafe.putLong(descsPtr + 24, 0);

                    // Column 1: VARCHAR "s" with max size 8 to trigger truncation on element 2
                    final long desc1 = descsPtr + descSize;
                    Unsafe.putLong(desc1, nameS.ptr());
                    Unsafe.putLong(desc1 + 8, nameS.size());
                    Unsafe.putInt(desc1 + 16, ColumnType.VARCHAR);
                    Unsafe.putInt(desc1 + 20, 8);
                    Unsafe.putLong(desc1 + 24, 0);

                    // Fast path: capacity >= element count extracts all 3 rows in one pass
                    stringBuf.clear();
                    try (NativeByteSink nativeSink = stringBuf.borrowDirectByteSink()) {
                        final int count = parser.queryAndExtractArray(
                                jsonSink, result, descsPtr, resultsPtr, colCount, 4, nativeSink.ptr()
                        );
                        Assert.assertEquals(3, count);
                    }
                    Assert.assertEquals(SimdJsonError.SUCCESS, result.getError());
                    Assert.assertEquals(SimdJsonType.OBJECT, result.getType());
                    assertBulkObjectExtraction(resultsPtr, colCount, resultSize, stringBuf);

                    // Capacity-too-small path returns negated element count (-3)
                    stringBuf.clear();
                    try (NativeByteSink nativeSink = stringBuf.borrowDirectByteSink()) {
                        final int count = parser.queryAndExtractArray(
                                jsonSink, result, descsPtr, resultsPtr, colCount, 1, nativeSink.ptr()
                        );
                        Assert.assertEquals(-3, count);
                    }
                    Assert.assertEquals(SimdJsonError.SUCCESS, result.getError());
                    Assert.assertEquals(SimdJsonType.OBJECT, result.getType());

                    // Fallback extractAllArrayElements() into a freshly zeroed buffer
                    resultsPtr = Unsafe.free(resultsPtr, resultsSize, MemoryTag.NATIVE_DEFAULT);
                    resultsSize = 3L * colCount * resultSize;
                    resultsPtr = Unsafe.calloc(resultsSize, MemoryTag.NATIVE_DEFAULT);
                    stringBuf.clear();
                    try (NativeByteSink nativeSink = stringBuf.borrowDirectByteSink()) {
                        parser.extractAllArrayElements(
                                jsonSink, true, descsPtr, resultsPtr, colCount, 3, nativeSink.ptr()
                        );
                    }
                    assertBulkObjectExtraction(resultsPtr, colCount, resultSize, stringBuf);

                    // Scalar array extraction via extractAllArrayElements()
                    jsonSink.clear();
                    jsonSink.put(scalarArrayJson);
                    resultsPtr = Unsafe.free(resultsPtr, resultsSize, MemoryTag.NATIVE_DEFAULT);
                    resultsSize = 3L * resultSize;
                    resultsPtr = Unsafe.calloc(resultsSize, MemoryTag.NATIVE_DEFAULT);
                    stringBuf.clear();
                    try (NativeByteSink nativeSink = stringBuf.borrowDirectByteSink()) {
                        parser.extractAllArrayElements(
                                jsonSink, false, descsPtr, resultsPtr, 1, 3, nativeSink.ptr()
                        );
                    }
                    Assert.assertEquals(SimdJsonError.SUCCESS, Unsafe.getInt(resultsPtr + 8));
                    Assert.assertEquals(10, (int) Unsafe.getLong(resultsPtr));
                    Assert.assertEquals(SimdJsonError.SUCCESS, Unsafe.getInt(resultsPtr + resultSize + 8));
                    Assert.assertEquals(SimdJsonType.NULL, Unsafe.getInt(resultsPtr + resultSize + 12));
                    Assert.assertEquals(Numbers.INT_NULL, (int) Unsafe.getLong(resultsPtr + resultSize));
                    Assert.assertEquals(SimdJsonError.SUCCESS, Unsafe.getInt(resultsPtr + 2L * resultSize + 8));
                    Assert.assertEquals(-5, (int) Unsafe.getLong(resultsPtr + 2L * resultSize));

                    // Empty and invalid JSON arrays return 0 from countArrayElements()
                    jsonSink.clear();
                    jsonSink.put("[]");
                    Assert.assertEquals(0, parser.countArrayElements(jsonSink, result));
                    jsonSink.clear();
                    jsonSink.put("not json");
                    Assert.assertEquals(0, parser.countArrayElements(jsonSink, result));
                } finally {
                    if (resultsPtr != 0) {
                        Unsafe.free(resultsPtr, resultsSize, MemoryTag.NATIVE_DEFAULT);
                    }
                    Unsafe.free(descsPtr, (long) colCount * descSize, MemoryTag.NATIVE_DEFAULT);
                }
            }
        });
    }

    @Test
    public void testQueryPathBoolean() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Assert.assertFalse(parser.queryPointerBoolean(json, path2Pointer(".hasChildren"), result));
            Assert.assertTrue(parser.queryPointerBoolean(json, path2Pointer(".pets[1].scratches"), result));
            Assert.assertEquals(SimdJsonType.BOOLEAN, result.getType());
        });
    }

    @Test
    public void testQueryPathDouble() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Assert.assertEquals(5.6, parser.queryPointerDouble(json, path2Pointer(".height"), result), 0.0001);
            Assert.assertEquals(SimdJsonType.NUMBER, result.getType());
        });
    }

    @Test
    public void testQueryPathLong() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Assert.assertEquals(30, parser.queryPointerLong(json, path2Pointer(".age"), result));
            Assert.assertEquals(SimdJsonType.NUMBER, result.getType());
        });
    }

    @Test
    public void testQueryPathLongBignum() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long res = parser.queryPointerLong(json, path2Pointer(".bignum"), result);
            Assert.assertEquals(Long.MIN_VALUE, res);
            Assert.assertEquals(SimdJsonError.NUMBER_OUT_OF_RANGE, result.getError());
            Assert.assertEquals(SimdJsonType.NUMBER, result.getType());
        });
    }

    @Test
    public void testQueryPathLongU64() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long res = parser.queryPointerLong(json, path2Pointer(".u64_val"), result);
            Assert.assertEquals(Long.MIN_VALUE, res);
            Assert.assertEquals(SimdJsonError.NUMBER_OUT_OF_RANGE, result.getError());
            Assert.assertEquals(SimdJsonType.NUMBER, result.getType());
        });
    }

    @Test
    public void testQueryPathUtf8() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (DirectUtf8Sink dest = new DirectUtf8Sink(1000)) {
                parser.queryPointerUtf8(json, path2Pointer(".name"), result, dest, 100);
                Assert.assertEquals("John", dest.toString());
                Assert.assertTrue(dest.isAscii());

                GcUtf8String descriptionPath = path2Pointer(".description");
                dest.clear();
                parser.queryPointerUtf8(json, descriptionPath, result, dest, 100);
                Assert.assertEquals(description.substring(0, 100), dest.toString());
                Assert.assertTrue(dest.isAscii());

                // The maxLen == 272 chops one of the unicode characters and unless
                // the copy is handled with utf-8-aware logic it would produce a string
                // with an invalid utf-8 sequence.
                dest.clear();
                parser.queryPointerUtf8(json, descriptionPath, result, dest, 272);
                // The string is expected to be truncated at the last valid utf-8 sequence: 270 instead of 272.
                Assert.assertEquals(270, dest.size());
                Assert.assertFalse(dest.isAscii());

                // This ends up decoding just fine as UTF-8 and is shorter than the maxLen.
                Assert.assertEquals(description.substring(0, 262), dest.toString());
            }
        });
    }

    @Test
    public void testQueryPointerLong() throws Exception {
        TestUtils.assertMemoryLeak(() -> Assert.assertEquals(30, parser.queryPointerLong(json, new GcUtf8String("/age"), result)));
    }

    @Test
    public void testQueryValue() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int cap = 1000;
            try (DirectUtf8Sink dest = new DirectUtf8Sink(cap)) {
                final long ret1 = parser.queryPointerValue(json, path2Pointer(".name"), result, dest, cap);
                Assert.assertEquals(0, ret1);
                Assert.assertEquals(SimdJsonError.SUCCESS, result.getError());
                Assert.assertEquals(SimdJsonType.STRING, result.getType());
                Assert.assertEquals(SimdJsonNumberType.UNSET, result.getNumberType());
                Assert.assertEquals("John", dest.toString());

                dest.clear();

                final long ret2 = parser.queryPointerValue(json, path2Pointer(".age"), result, dest, cap);
                Assert.assertEquals(30, ret2);
                Assert.assertEquals(SimdJsonError.SUCCESS, result.getError());
                Assert.assertEquals(SimdJsonType.NUMBER, result.getType());
                Assert.assertEquals(SimdJsonNumberType.SIGNED_INTEGER, result.getNumberType());
                Assert.assertEquals(0, dest.size());

                final long ret3 = parser.queryPointerValue(json, path2Pointer(".height"), result, dest, cap);
                final double ret3Double = Double.longBitsToDouble(ret3);
                Assert.assertEquals(5.6, ret3Double, 0.000001);
                Assert.assertEquals(SimdJsonError.SUCCESS, result.getError());
                Assert.assertEquals(SimdJsonType.NUMBER, result.getType());
                Assert.assertEquals(SimdJsonNumberType.FLOATING_POINT_NUMBER, result.getNumberType());
                Assert.assertEquals(0, dest.size());

                final long ret4 = parser.queryPointerValue(json, path2Pointer(".hasChildren"), result, dest, cap);
                Assert.assertEquals(0, ret4);
                Assert.assertEquals(SimdJsonError.SUCCESS, result.getError());
                Assert.assertEquals(SimdJsonType.BOOLEAN, result.getType());
                Assert.assertEquals(SimdJsonNumberType.UNSET, result.getNumberType());
                Assert.assertEquals(0, dest.size());

                final long ret5 = parser.queryPointerValue(json, path2Pointer(".hasPets"), result, dest, cap);
                Assert.assertEquals(1, ret5);
                Assert.assertEquals(SimdJsonError.SUCCESS, result.getError());
                Assert.assertEquals(SimdJsonType.BOOLEAN, result.getType());
                Assert.assertEquals(SimdJsonNumberType.UNSET, result.getNumberType());
                Assert.assertEquals(0, dest.size());

                final long ret6 = parser.queryPointerValue(json, path2Pointer(".nothing"), result, dest, cap);
                Assert.assertEquals(0, ret6);
                Assert.assertEquals(SimdJsonError.SUCCESS, result.getError());
                Assert.assertEquals(SimdJsonType.NULL, result.getType());
                Assert.assertEquals(SimdJsonNumberType.UNSET, result.getNumberType());
                Assert.assertEquals(0, dest.size());

                final long ret7 = parser.queryPointerValue(json, path2Pointer(".u64_val"), result, dest, cap);
                Assert.assertEquals(-2L, ret7);
                Assert.assertEquals(SimdJsonError.SUCCESS, result.getError());
                Assert.assertEquals(SimdJsonType.NUMBER, result.getType());
                Assert.assertEquals(SimdJsonNumberType.UNSIGNED_INTEGER, result.getNumberType());
                Assert.assertEquals(0, dest.size());

                final long ret8 = parser.queryPointerValue(json, path2Pointer(".bignum"), result, dest, cap);
                Assert.assertEquals(0, ret8);
                Assert.assertEquals(SimdJsonError.SUCCESS, result.getError());
                Assert.assertEquals(SimdJsonType.NUMBER, result.getType());
                Assert.assertEquals(SimdJsonNumberType.BIG_INTEGER, result.getNumberType());
                Assert.assertEquals("12345678901234567890123456789012345678901234567890", dest.toString());
                dest.clear();

                final long ret9 = parser.queryPointerValue(json, path2Pointer(".pets"), result, dest, cap);
                Assert.assertEquals(0, ret9);
                Assert.assertEquals(SimdJsonError.SUCCESS, result.getError());
                Assert.assertEquals(SimdJsonType.ARRAY, result.getType());
                Assert.assertEquals(SimdJsonNumberType.UNSET, result.getNumberType());
                Assert.assertEquals("[\n" +
                        "    {\"name\": \"Max\", \"species\": \"Dog\"},\n" +
                        "    {\"name\": \"Whiskers\", \"species\": \"Cat\", \"scratches\": true}\n" +
                        "  ]", dest.toString());
                dest.clear();

                final long ret10 = parser.queryPointerValue(json, path2Pointer(".pets[0]"), result, dest, cap);
                Assert.assertEquals(0, ret10);
                Assert.assertEquals(SimdJsonError.SUCCESS, result.getError());
                Assert.assertEquals(SimdJsonType.OBJECT, result.getType());
                Assert.assertEquals(SimdJsonNumberType.UNSET, result.getNumberType());
                Assert.assertEquals("{\"name\": \"Max\", \"species\": \"Dog\"}", dest.toString());
                dest.clear();

                final long ret11 = parser.queryPointerValue(json, path2Pointer(".nonexistent"), result, dest, cap);
                Assert.assertEquals(0, ret11);
                Assert.assertEquals(SimdJsonError.NO_SUCH_FIELD, result.getError());
                Assert.assertEquals(SimdJsonType.UNSET, result.getType());
                Assert.assertEquals(SimdJsonNumberType.UNSET, result.getNumberType());
                Assert.assertEquals(0, dest.size());
            }
        });
    }

    @Test
    public void testResultKeepClosedReopenAndClose() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long memBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
            final long openBefore = SimdJsonResult.getOpenCount();
            final long totalBefore = SimdJsonResult.getTotalOpenCount();
            try (SimdJsonResult r = new SimdJsonResult(true)) {
                Assert.assertEquals(0, r.ptr());
                Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - memBefore);
                Assert.assertEquals(openBefore, SimdJsonResult.getOpenCount());
                Assert.assertEquals(totalBefore, SimdJsonResult.getTotalOpenCount());

                // Closing an already closed result is a no-op.
                r.close();
                Assert.assertEquals(0, r.ptr());
                Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - memBefore);
                Assert.assertEquals(openBefore, SimdJsonResult.getOpenCount());

                // reopen() allocates the fixed 16-byte struct once and is idempotent.
                r.reopen();
                final long ptr = r.ptr();
                Assert.assertNotEquals(0, ptr);
                Assert.assertEquals(16, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - memBefore);
                Assert.assertEquals(openBefore + 1, SimdJsonResult.getOpenCount());
                Assert.assertEquals(totalBefore + 1, SimdJsonResult.getTotalOpenCount());
                r.reopen();
                Assert.assertEquals(ptr, r.ptr());
                Assert.assertEquals(16, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - memBefore);
                Assert.assertEquals(openBefore + 1, SimdJsonResult.getOpenCount());
                Assert.assertEquals(totalBefore + 1, SimdJsonResult.getTotalOpenCount());

                Assert.assertEquals(30, parser.queryPointerLong(json, path2Pointer(".age"), r));
                Assert.assertEquals(SimdJsonError.SUCCESS, r.getError());
                Assert.assertEquals(SimdJsonType.NUMBER, r.getType());

                // close() releases back to 0 and is idempotent; reopening works again.
                r.close();
                Assert.assertEquals(0, r.ptr());
                Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - memBefore);
                Assert.assertEquals(openBefore, SimdJsonResult.getOpenCount());
                r.close();
                Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - memBefore);
                Assert.assertEquals(openBefore, SimdJsonResult.getOpenCount());

                r.reopen();
                Assert.assertNotEquals(0, r.ptr());
                Assert.assertEquals(16, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - memBefore);
                Assert.assertEquals(openBefore + 1, SimdJsonResult.getOpenCount());
                Assert.assertEquals(totalBefore + 2, SimdJsonResult.getTotalOpenCount());
                Assert.assertEquals(30, parser.queryPointerLong(json, path2Pointer(".age"), r));
                Assert.assertEquals(SimdJsonError.SUCCESS, r.getError());
            }
            Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - memBefore);
            Assert.assertEquals(openBefore, SimdJsonResult.getOpenCount());
            Assert.assertEquals(totalBefore + 2, SimdJsonResult.getTotalOpenCount());
        });
    }

    @Test
    public void testScenariosBoolean() throws Exception {
        testScenarios("queryPointerBoolean", (json, dest, scenario, path) -> {
            final boolean res = parser.queryPointerBoolean(json, path, result);
            Value<Boolean> actual = new Value<>(
                    result.getError(),
                    result.getType(),
                    result.getNumberType(),
                    res
            );
            Assert.assertEquals(scenario.expectedBoolean, actual);
        });
    }

    @Test
    public void testScenariosDouble() throws Exception {
        testScenarios("queryPointerDouble", (json, dest, scenario, path) -> {
            final double res = parser.queryPointerDouble(json, path, result);
            Value<Double> actual = new Value<>(
                    result.getError(),
                    result.getType(),
                    result.getNumberType(),
                    res
            );
            Assert.assertEquals(scenario.expectedDouble, actual);
        });
    }

    @Test
    public void testScenariosInt() throws Exception {
        testScenarios("queryPointerInt", (json, dest, scenario, path) -> {
            final int res = parser.queryPointerInt(json, path, result);
            Value<Integer> actual = new Value<>(
                    result.getError(),
                    result.getType(),
                    result.getNumberType(),
                    res
            );
            Assert.assertEquals(scenario.expectedInt, actual);
        });
    }

    @Test
    public void testScenariosLong() throws Exception {
        testScenarios("queryPointerLong", (json, dest, scenario, path) -> {
            final long res = parser.queryPointerLong(json, path, result);
            Value<Long> actual = new Value<>(
                    result.getError(),
                    result.getType(),
                    result.getNumberType(),
                    res
            );
            Assert.assertEquals(scenario.expectedLong, actual);
        });
    }

    @Test
    public void testScenariosShort() throws Exception {
        testScenarios("queryPointerShort", (json, dest, scenario, path) -> {
            final short res = parser.queryPointerShort(json, path, result);
            Value<Short> actual = new Value<>(
                    result.getError(),
                    result.getType(),
                    result.getNumberType(),
                    res
            );
            Assert.assertEquals(scenario.expectedShort, actual);
        });
    }

    @Test
    public void testScenariosUtf8() throws Exception {
        testScenarios("queryPointerUtf8", (json, dest, scenario, path) -> {
            parser.queryPointerUtf8(json, path, result, dest, 1000);
            Value<String> actual = new Value<>(
                    result.getError(),
                    result.getType(),
                    result.getNumberType(),
                    dest.toString()
            );
            Assert.assertEquals(scenario.expectedString, actual);
        });
    }

    @Test
    public void testScenariosValue() throws Exception {
        testScenarios("queryPointerValue", (json, dest, scenario, path) -> {
            final long res = parser.queryPointerValue(json, path, result, dest, 1000);
            Value<Long> actual = new Value<>(
                    result.getError(),
                    result.getType(),
                    result.getNumberType(),
                    res,
                    dest.toString()
            );
            Assert.assertEquals(scenario.expectedValue, actual);
        });
    }

    @Test
    public void testResultIsTruncated() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final GcUtf8String namePtr = path2Pointer(".name");
            final GcUtf8String descPtr = path2Pointer(".description");
            final GcUtf8String agePtr = path2Pointer(".age");
            try (DirectUtf8Sink dest = new DirectUtf8Sink(256)) {
                // Exact fit: "John" is 4 bytes -> not truncated.
                dest.clear();
                parser.queryPointerValue(json, namePtr, result, dest, 4);
                Assert.assertEquals(SimdJsonError.SUCCESS, result.getError());
                Assert.assertEquals(SimdJsonType.STRING, result.getType());
                Assert.assertFalse(result.isTruncated());
                Assert.assertEquals("John", dest.toString());

                // Smaller maxSize: "John" with maxSize=3 -> truncated.
                dest.clear();
                parser.queryPointerValue(json, namePtr, result, dest, 3);
                Assert.assertEquals(SimdJsonError.SUCCESS, result.getError());
                Assert.assertEquals(SimdJsonType.STRING, result.getType());
                Assert.assertTrue(result.isTruncated());
                Assert.assertEquals("Joh", dest.toString());

                // Larger maxSize on a multi-byte UTF-8 string that still exceeds maxSize -> truncated.
                dest.clear();
                parser.queryPointerUtf8(json, descPtr, result, dest, 64);
                Assert.assertEquals(SimdJsonError.SUCCESS, result.getError());
                Assert.assertEquals(SimdJsonType.STRING, result.getType());
                Assert.assertTrue(result.isTruncated());

                // Non-string scalar resets truncated back to false.
                dest.clear();
                Assert.assertEquals(30L, parser.queryPointerValue(json, agePtr, result, dest, 3));
                Assert.assertEquals(SimdJsonError.SUCCESS, result.getError());
                Assert.assertEquals(SimdJsonType.NUMBER, result.getType());
                Assert.assertFalse(result.isTruncated());
            }
        });
    }

    @Test
    public void testStringAbsent() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (DirectUtf8Sink dest = new DirectUtf8Sink(100)) {
                parser.queryPointerUtf8(json, path2Pointer(".nonexistent"), result, dest, 100);
                Assert.assertEquals("", dest.toString());
                Assert.assertEquals(SimdJsonType.UNSET, result.getType());
            }
        });
    }

    @Test
    public void testStringNull() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (DirectUtf8Sink dest = new DirectUtf8Sink(100)) {
                parser.queryPointerUtf8(json, path2Pointer(".nothing"), result, dest, 100);
                Assert.assertEquals("", dest.toString());
                Assert.assertEquals(SimdJsonType.NULL, result.getType());
            }
        });
    }

    private static void assertBulkObjectExtraction(long resultsPtr, int colCount, int resultSize, DirectUtf8Sink stringBuf) {
        // Row 0: a=42, s="hello"
        final long r0c0 = resultsPtr;
        Assert.assertEquals(SimdJsonError.SUCCESS, Unsafe.getInt(r0c0 + 8));
        Assert.assertEquals(SimdJsonType.NUMBER, Unsafe.getInt(r0c0 + 12));
        Assert.assertEquals(42, (int) Unsafe.getLong(r0c0));

        final long r0c1 = resultsPtr + resultSize;
        Assert.assertEquals(SimdJsonError.SUCCESS, Unsafe.getInt(r0c1 + 8));
        Assert.assertEquals(SimdJsonType.STRING, Unsafe.getInt(r0c1 + 12));
        Assert.assertEquals(0, Unsafe.getInt(r0c1 + 20));
        final long packed = Unsafe.getLong(r0c1);
        final int offset = (int) (packed >>> 32);
        final int len = (int) (packed & 0xFFFFFFFFL);
        final DirectUtf8String view = new DirectUtf8String();
        view.of(stringBuf.ptr() + offset, stringBuf.ptr() + offset + len, true);
        TestUtils.assertEquals("hello", view);

        // Row 1: a=null, s missing
        final long r1c0 = resultsPtr + (long) colCount * resultSize;
        Assert.assertEquals(SimdJsonError.SUCCESS, Unsafe.getInt(r1c0 + 8));
        Assert.assertEquals(SimdJsonType.NULL, Unsafe.getInt(r1c0 + 12));
        Assert.assertEquals(Numbers.INT_NULL, (int) Unsafe.getLong(r1c0));

        final long r1c1 = r1c0 + resultSize;
        Assert.assertEquals(SimdJsonError.NO_SUCH_FIELD, Unsafe.getInt(r1c1 + 8));

        // Row 2: a=-7, s truncated (> 8 bytes)
        final long r2c0 = resultsPtr + 2L * colCount * resultSize;
        Assert.assertEquals(SimdJsonError.SUCCESS, Unsafe.getInt(r2c0 + 8));
        Assert.assertEquals(-7, (int) Unsafe.getLong(r2c0));

        final long r2c1 = r2c0 + resultSize;
        Assert.assertEquals(SimdJsonError.SUCCESS, Unsafe.getInt(r2c1 + 8));
        Assert.assertEquals(SimdJsonType.STRING, Unsafe.getInt(r2c1 + 12));
        Assert.assertEquals(1, Unsafe.getInt(r2c1 + 20));
    }

    private static void assertLibraryExportsMangledStackArgSymbols(
            String libPath,
            byte[] binary,
            boolean isDarwin,
            ObjList<Method> stackArgNatives
    ) {
        final String classPrefix = "Java_" + SimdJsonParser.class.getName().replace('.', '_') + "_";
        for (int i = 0, n = stackArgNatives.size(); i < n; i++) {
            final Method method = stackArgNatives.getQuick(i);
            final String shortSymbol = classPrefix + method.getName().replace("_", "_1");
            final String longSymbol = shortSymbol + "__" + jniParameterSignature(method);
            Assert.assertTrue(
                    libPath + " must export signature-mangled JNI symbol " + longSymbol + " (rebuild native libs?)",
                    containsExportedSymbol(binary, longSymbol, isDarwin)
            );
            Assert.assertFalse(
                    libPath + " must not export unmangled short JNI symbol " + shortSymbol,
                    containsExportedSymbol(binary, shortSymbol, isDarwin)
            );
        }
    }

    private static boolean containsExportedSymbol(byte[] binary, String symbol, boolean isDarwin) {
        final byte[] pattern = ((isDarwin ? "_" : "") + symbol).getBytes(StandardCharsets.US_ASCII);
        final int patternLen = pattern.length;
        outer:
        for (int i = 0, limit = binary.length - patternLen; i < limit; i++) {
            if (i > 0 && binary[i - 1] != 0) {
                continue;
            }
            if (binary[i + patternLen] != 0) {
                continue;
            }
            for (int j = 0; j < patternLen; j++) {
                if (binary[i + j] != pattern[j]) {
                    continue outer;
                }
            }
            return true;
        }
        return false;
    }

    private static String escape(String json) {
        return json.replace("\"", "\\\"");
    }

    private static boolean hasStackArguments(Method method) {
        // JNIEnv, and the class or the instance
        int integerRegisterCount = 2;
        int floatRegisterCount = 0;
        for (Class<?> type : method.getParameterTypes()) {
            if (type == float.class || type == double.class) {
                if (floatRegisterCount++ >= 8) {
                    return true;
                }
            } else if (integerRegisterCount++ >= 8) {
                return true;
            }
        }
        return false;
    }

    private static String jniParameterSignature(Method method) {
        final StringBuilder sb = new StringBuilder();
        for (Class<?> type : method.getParameterTypes()) {
            if (type == boolean.class) {
                sb.append('Z');
            } else if (type == byte.class) {
                sb.append('B');
            } else if (type == char.class) {
                sb.append('C');
            } else if (type == short.class) {
                sb.append('S');
            } else if (type == int.class) {
                sb.append('I');
            } else if (type == long.class) {
                sb.append('J');
            } else if (type == float.class) {
                sb.append('F');
            } else if (type == double.class) {
                sb.append('D');
            } else {
                throw new AssertionError("Unsupported JNI parameter type in " + method.getName() + ": " + type.getName());
            }
        }
        return sb.toString();
    }

    private static GcUtf8String path2Pointer(String path) {
        try (DirectUtf8Sink dest = new DirectUtf8Sink(100)) {
            SimdJsonParser.convertJsonPathToPointer(new GcUtf8String(path), dest);
            return new GcUtf8String(dest.toString());
        }
    }

    private static void testListScenario(
            String method,
            ScenarioTestCode testCode,
            Scenario scenario,
            DirectUtf8Sink json,
            DirectUtf8Sink dest
    ) {
        json.clear();
        json.put('[');
        json.put(scenario.json);
        json.put(']');
        dest.clear();

        try {
            testCode.run(json, dest, scenario, ELEM_0_POINTER);
        } catch (AssertionError e) {
            final String message = "List scenario failed for call `parser." + method +
                    "(\"[" + escape(scenario.json) + "]\", \"" + ELEM_0_POINTER + "\", ..)`. Error: " + e.getMessage();
            throw new AssertionError(message, e);
        }
    }

    private static void testScalarScenario(
            String method,
            ScenarioTestCode testCode,
            Scenario scenario,
            DirectUtf8Sink json,
            DirectUtf8Sink dest
    ) {
        json.clear();
        json.put(scenario.json);
        dest.clear();

        try {
            testCode.run(json, dest, scenario, ROOT_POINTER);
        } catch (AssertionError e) {
            final String message = "Scalar scenario failed for call `parser." + method +
                    "(\"" + escape(scenario.json) + "\", \"" + ROOT_POINTER + "\", ..)`. Error: " + e.getMessage();
            throw new AssertionError(message, e);
        }
    }

    private void testScenarios(String method, ScenarioTestCode testCode) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (
                    DirectUtf8Sink json = new DirectUtf8Sink(1000);
                    DirectUtf8Sink dest = new DirectUtf8Sink(1000)
            ) {
                for (Scenario scenario : SCENARIOS) {
                    testScalarScenario(method, testCode, scenario, json, dest);
                    testListScenario(method, testCode, scenario, json, dest);
                }
            }
        });
    }

    private interface ScenarioTestCode {
        void run(
                DirectUtf8Sequence json,
                DirectUtf8Sink dest,
                Scenario scenario,
                DirectUtf8Sequence path
        );
    }

    private static class Scenario {
        public final Value<Boolean> expectedBoolean;
        public final Value<Double> expectedDouble;
        public final Value<Integer> expectedInt;
        public final Value<Long> expectedLong;
        public final Value<Short> expectedShort;
        public final Value<String> expectedString;
        public final Value<Long> expectedValue;
        public final String json;

        public Scenario(
                String json,
                Value<Boolean> expectedBoolean,
                Value<Short> expectedShort,
                Value<Integer> expectedInt,
                Value<Long> expectedLong,
                Value<Double> expectedDouble,
                Value<String> expectedString,
                Value<Long> expectedValue
        ) {
            this.json = json;
            this.expectedBoolean = expectedBoolean;
            this.expectedShort = expectedShort;
            this.expectedInt = expectedInt;
            this.expectedLong = expectedLong;
            this.expectedDouble = expectedDouble;
            this.expectedString = expectedString;
            this.expectedValue = expectedValue;
        }
    }

    private static class Value<T> {
        String buffer = null;
        int error;
        int numberType;
        int type;
        T value;

        public Value(int error, int type, int numberType, T value) {
            this.error = error;
            this.type = type;
            this.value = value;
        }

        public Value(int error, int type, int numberType, T value, String buffer) {
            this.error = error;
            this.type = type;
            this.numberType = numberType;
            this.value = value;
            this.buffer = buffer;
        }

        @Override
        public boolean equals(Object obj) {
            if (obj instanceof Value) {
                Value<?> other = (Value<?>) obj;
                return error == other.error &&
                        type == other.type &&
                        numberType == other.numberType &&
                        Objects.equals(value, other.value) &&
                        Objects.equals(buffer, other.buffer);
            }
            return false;
        }

        @Override
        public String toString() {
            final String errorStr = SimdJsonError.getMessage(error).split(":")[0];
            if (buffer != null) {
                return "error=" + errorStr +
                        ", type=" + SimdJsonType.nameOf(type) +
                        ", numberType=" + SimdJsonNumberType.nameOf(numberType) +
                        ", value=" + value +
                        ", buffer=" + buffer;
            } else {
                return "error=" + errorStr +
                        ", type=" + SimdJsonType.nameOf(type) +
                        ", numberType=" + SimdJsonNumberType.nameOf(numberType) +
                        ", value=" + value;
            }
        }
    }

    static {
        // log is needed to greedily allocate logger infra and
        // exclude it from leak detector
        LogFactory.getLog(SimdJsonParserTest.class);
    }
}
