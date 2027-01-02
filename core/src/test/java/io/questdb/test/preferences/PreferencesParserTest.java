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

package io.questdb.test.preferences;

import io.questdb.cairo.CairoException;
import io.questdb.cutlass.json.JsonException;
import io.questdb.preferences.PreferencesParser;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.test.tools.TestUtils.assertContains;
import static io.questdb.test.tools.TestUtils.assertEquals;
import static org.junit.Assert.fail;

public class PreferencesParserTest extends AbstractCairoTest {

    @Test
    public void testArrays() throws Exception {
        assertWithParser((parser, sink, parserMap) -> {
            final String[] documents = {
                    "{\"key\":[]}",
                    "{\"key\":[\"value\"]}",
                    "{\"key\":[[\"value\"]]}",
                    "{\"key\":[{\"key1\":\"value\"}]}",
                    "[]",
                    "[\"key\"]",
                    "[{\"key\":\"value\"}]",
            };
            for (String document : documents) {
                assertError(parser, sink, document, "Arrays are not supported");
            }
        });
    }

    @Test
    public void testContentAfterObject() throws Exception {
        assertWithParser((parser, sink, parserMap) -> {
            // the value must not replace the one of key1
            assertError(parser, sink, "{\"key1\":\"value1\"},\"key2\":\"value2\"", "Unexpected attribute after the object");
            assertError(parser, sink, "{\"key1\":\"value1\"}{\"key2\":\"value2\"}", "{ is not expected here");
            assertError(parser, sink, "{\"key1\":\"value1\"} key2", "Unexpected symbol");
            assertParses(parser, sink, parserMap, "{\"key1\":\"value1\"} \r\n", "key1", "value1");
        });
    }

    @Test
    public void testControlCharacters() throws Exception {
        assertWithParser((parser, sink, parserMap) -> {
            // JSON allows them in a string only as escape sequences
            for (char c = 0; c < ' '; c++) {
                assertError(parser, sink, "{\"key\":\"a" + c + "b\"}", "Unescaped control character");
                assertError(parser, sink, "{\"k" + c + "ey\":\"value\"}", "Unescaped control character");
                final String escaped = String.format("a\\u%04xb", (int) c);
                assertParses(parser, sink, parserMap, "{\"key\":\"" + escaped + "\"}", "key", escaped);
                assertParses(parser, sink, parserMap, "{\"" + escaped + "\":\"value\"}", escaped, "value");
            }
            // it allows all others as they are, the ones Unicode calls control characters or line breaks included
            final String allowed = " \u007f\u0080\u009f\u2028\u2029\uffff\ud83d\ude02";
            assertParses(parser, sink, parserMap, "{\"" + allowed + "\":\"" + allowed + "\"}", allowed, allowed);
        });
    }

    @Test
    public void testCutOffDocument() throws Exception {
        assertWithParser((parser, sink, parserMap) -> {
            final String document = "{\"key1\":\"value1\", \"key2\" : 12 ,\"key3\":\"a\\\"\\\\\\u00e9\u00e9\"}";
            // where the document stops: in a string, right after a backslash in it, or in the number
            boolean isInString = false;
            boolean isAfterBackslash = false;
            boolean isInNumber = false;
            for (int i = 0, n = document.length(); i < n; i++) {
                final String error = i == 0 ? "Object expected" : isInString || isInNumber ? "JSON lexer cache is disabled" : "Unterminated object";
                assertError(parser, sink, document.substring(0, i), error);

                final char c = document.charAt(i);
                if (c == '"' && !isAfterBackslash) {
                    isInString = !isInString;
                }
                isAfterBackslash = c == '\\' && !isAfterBackslash;
                isInNumber = !isInString && (c == '1' || c == '2');
            }
            assertParses(parser, sink, parserMap, document, "key1", "value1", "key2", "12", "key3", "a\\\"\\\\\\u00e9\u00e9");
        });
    }

    @Test
    public void testEscapeSequences() throws Exception {
        assertWithParser((parser, sink, parserMap) -> {
            for (char c = ' '; c <= '~'; c++) {
                final String value = "a\\" + c + "b";
                if ("\"\\/bfnrt".indexOf(c) > -1) {
                    assertParses(parser, sink, parserMap, "{\"key\":\"" + value + "\"}", "key", value);
                } else {
                    assertError(parser, sink, "{\"key\":\"" + value + "\"}", "Invalid escape sequence");
                    assertError(parser, sink, "{\"" + value + "\":\"value\"}", "Invalid escape sequence");
                }
            }

            // each of the four digits of a \\u sequence
            for (int digit = 0; digit < 4; digit++) {
                for (char c = ' '; c <= '~'; c++) {
                    if (c == '"' || c == '\\') {
                        continue; // these end the string, or start another sequence
                    }
                    final String value = "\\u" + "0".repeat(digit) + c + "0".repeat(3 - digit);
                    if ("0123456789abcdefABCDEF".indexOf(c) > -1) {
                        assertParses(parser, sink, parserMap, "{\"key\":\"" + value + "\"}", "key", value);
                    } else {
                        assertError(parser, sink, "{\"key\":\"" + value + "\"}", "Invalid escape sequence");
                    }
                }
                // too few digits, at the end of the string and before another character; the lexer reads the value into the
                // buffer that held the name, whose remaining characters are digits and must not complete the sequence
                assertError(parser, sink, "{\"abcdef\":\"\\u" + "0".repeat(digit) + "\"}", "Invalid escape sequence");
                assertError(parser, sink, "{\"key\":\"\\u" + "0".repeat(digit) + "\\n\"}", "Invalid escape sequence");
            }
            // a digit, but not a hexadecimal one in JSON
            assertError(parser, sink, "{\"key\":\"\\u004\uff11\"}", "Invalid escape sequence");
            // sequences in a row
            assertParses(parser, sink, parserMap, "{\"key\":\"\\\\\\\\n\\ud83d\\ude02\\\"\"}", "key", "\\\\\\\\n\\ud83d\\ude02\\\"");
            assertError(parser, sink, "{\"key\":\"\\\\\\q\"}", "Invalid escape sequence");
        });
    }

    @Test
    public void testFragmentedInputNotSupported() throws Exception {
        assertMemoryLeak(() -> {
            final CharSequenceObjHashMap<CharSequence> parserMap = new CharSequenceObjHashMap<>();
            try (PreferencesParser parser = new PreferencesParser(engine.getConfiguration(), parserMap)) {
                try (DirectUtf8Sink sink = new DirectUtf8Sink(1024)) {
                    sink.put("{\"key1\":\"value1\",");
                    parser.parse(sink);

                    sink.clear();
                    sink.put("\"key2\":\"va");
                    try {
                        parser.parse(sink);
                        fail();
                    } catch (JsonException e) {
                        assertEquals("JSON lexer cache is disabled", e.getFlyweightMessage());
                    }
                }
            }
        });
    }

    @Test
    public void testNoObject() throws Exception {
        assertWithParser((parser, sink, parserMap) -> {
            assertError(parser, sink, "", "Object expected");
            assertError(parser, sink, " \t\r\n", "Object expected");
            // an empty object is one
            assertParses(parser, sink, parserMap, "{}");
            assertParses(parser, sink, parserMap, " { } ");
        });
    }

    @Test
    public void testParser() throws Exception {
        assertMemoryLeak(() -> {
            final CharSequenceObjHashMap<CharSequence> parserMap = new CharSequenceObjHashMap<>();
            try (PreferencesParser parser = new PreferencesParser(engine.getConfiguration(), parserMap)) {
                try (DirectUtf8Sink sink = new DirectUtf8Sink(1024)) {
                    // positive case
                    sink.put("{\"key1\":\"value1\",\"key2\":\"value2\",\"key3\":\"value3\"}");
                    parser.parse(sink);

                    // nested object
                    assertError(
                            parser,
                            sink,
                            "{\"key1\":\"value1\",\"key2\":{\"key3\":\"value3\"}}",
                            "unexpected input format [code=1, state=1]"
                    );

                    // missing object start
                    assertError(
                            parser,
                            sink,
                            "\"key1\":\"value1\",\"key2\":\"value2\"}",
                            "Unexpected quote '\"'"
                    );

                    // extra closing '}'
                    assertError(
                            parser,
                            sink,
                            "{\"key1\":\"value1\",\"key2\":\"value2\"}}",
                            "Dangling }"
                    );
                }
            }
        });
    }

    @Test
    public void testUnquotedValues() throws Exception {
        assertWithParser((parser, sink, parserMap) -> {
            assertParses(parser, sink, parserMap, "{\"key1\":-1.5e3,\"key2\":true,\"key3\":null}", "key1", "-1.5e3", "key2", "true", "key3", "null");
            // GET /settings quotes them, so what does not belong between quotes fails here too
            assertError(parser, sink, "{\"key\":a\"b}", "Unexpected quote '\"'");
            assertError(parser, sink, "{\"key\":D:\\questdb}", "Invalid escape sequence");
            // nor must the "n" that the name leaves in the lexer's buffer complete this sequence
            assertError(parser, sink, "{\"ken\":a\\}", "Invalid escape sequence");
            assertError(parser, sink, "{\"key\":a\u0001b}", "Unescaped control character");
        });
    }

    private static void assertError(PreferencesParser parser, DirectUtf8Sink sink, String preferences, String errorMessage) {
        parser.clear();
        sink.clear();
        sink.put(preferences);
        try {
            parser.parse(sink);
            parser.parseLast();
            fail("Exception expected: " + preferences);
        } catch (CairoException | JsonException e) {
            assertContains(e.getFlyweightMessage(), errorMessage);
        }
    }

    private static void assertParses(
            PreferencesParser parser,
            DirectUtf8Sink sink,
            CharSequenceObjHashMap<CharSequence> parserMap,
            String preferences,
            String... expectedKeysAndValues
    ) throws JsonException {
        parser.clear();
        sink.clear();
        sink.put(preferences);
        parser.parse(sink);
        parser.parseLast();
        Assert.assertEquals(preferences, expectedKeysAndValues.length / 2, parserMap.size());
        for (int i = 0; i < expectedKeysAndValues.length; i += 2) {
            assertEquals(expectedKeysAndValues[i], parserMap.keys().getQuick(i / 2));
            assertEquals(expectedKeysAndValues[i + 1], parserMap.get(expectedKeysAndValues[i]));
        }
    }

    private static void assertWithParser(ParserCode code) throws Exception {
        assertMemoryLeak(() -> {
            final CharSequenceObjHashMap<CharSequence> parserMap = new CharSequenceObjHashMap<>();
            try (
                    PreferencesParser parser = new PreferencesParser(engine.getConfiguration(), parserMap);
                    DirectUtf8Sink sink = new DirectUtf8Sink(1024)
            ) {
                code.run(parser, sink, parserMap);
            }
        });
    }

    @FunctionalInterface
    private interface ParserCode {
        void run(PreferencesParser parser, DirectUtf8Sink sink, CharSequenceObjHashMap<CharSequence> parserMap) throws Exception;
    }
}
