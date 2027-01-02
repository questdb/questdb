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

package io.questdb.test.griffin.batch;

import io.questdb.PropertyKey;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.json.SimdJsonParser;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;

/**
 * Compares JSON_EXTRACT of the Rust expression engine with LEGACY's, see
 * {@link NativeExpressionComparison}: every type it extracts, from every kind of JSON value, along paths that lead to a
 * value, to nothing and into documents that are no JSON.
 */
public class NativeJsonExpressionTest extends AbstractCairoTest {
    /**
     * A string that is ASCII but for a character it writes as an escape.
     */
    private static final Pattern ASCII_ESCAPE = Pattern.compile("\"[\\p{ASCII}&&[^\"]]*\\\\u(?!00[0-7]|[dD][89a-fA-F])[0-9a-fA-F]{4}");
    private static final String COLUMNS = "v, s, n";
    private static final String[] TYPES = {
            "BOOLEAN", "SHORT", "INT", "LONG", "FLOAT", "DOUBLE", "DATE", "TIMESTAMP", "TIMESTAMP_NS", "IPv4", "VARCHAR", "STRING"
    };
    private static final String[] VALUES = {
            "null", "true", "false", "0", "-1", "1", "127", "32767", "32768", "-32768", "-32769", "2147483647", "2147483648", "-2147483648",
            "-2147483649", "9223372036854775807", "-9223372036854775808", "9223372036854775808", "18446744073709551615", "18446744073709551616",
            "123456789012345678901234567890", "0.5", "-1.5", "1e3", "1.5e300", "1e400", "-0.0", "9.3e18", "3.4028236e38", "1e-320",
            "\"\"", "\"0\"", "\"12\"", "\"-12.5\"", "\"18446744073709551615\"", "\"text\"", "\"true\"", "\"null\"", "\" 5\"",
            "\"a\\\"b\\\\c\\n\"", "\"\u20ac \\u00e9\\ud83d\\ude00\"", "\"\u20ac and \ud83d\ude00\"", "\"\\ud83d\"",
            "[]", "[1, 2, [3, null]]", "{}", "{\"x\": {\"y\": \" z \"}}",
            // instants
            "\"2024\"", "\"2024-02\"", "\"2024-02-29\"", "\"2023-02-29\"", "\"2024-02-29T01\"", "\"2024-02-29 01:02\"", "\"2024-02-29T01:02:03\"",
            "\"2024-02-29T01:02:03.4\"", "\"2024-02-29T01:02:03.456Z\"", "\"2024-02-29T01:02:03.456789Z\"", "\"2024-02-29T01:02:03.456789123Z\"",
            "\"2024-02-29T01:02:03.4567891234Z\"", "\"2024-02-29T01:02:03.\"", "\"2024-02-29T01:02:03+01\"", "\"2024-02-29T01:02:03.5-0130\"",
            "\"2024-02-29T01:02:03.5+01:30\"", "\"2024-02-29T01:02:03.5+1\"", "\"2024-W09-4T01:02:03.5\"", "\"2020-W53\"", "\"2021-W53\"", "\"2024-W01-1 05:06 and more\"",
            "\"1969-12-31T23:59:59.999999999\"", "\"0001-01-01\"", "\"9999-12-31T23:59:59.999999\"", "\"-001-01-01\"", "\"1677-09-21T00:12:43.145224193\"",
            "\"1677-09-21T00:12:43.145224192\"", "\"2262-04-11T23:47:16.854775807\"", "\"2262-04-11T23:47:16.854775808\"", "\"1677\"", "\"2_24-01-01\"",
            "\"2024-02-29 UTC\"", "\"2024-02-29 +02\"", "\"24-02-29 z\"", "\"2024-02-29 01:02:03.5+0100\"", "\"12024-02-29 01:02:03-05:30\"", "\"24-02-29 01:02:03.1234Z\"",
            "\"24-02-29 24:02:03.-1Z\"", "\"24-02-29 01:02:03GMT+3\"", "\"24-02-29 01:02:03GMT+03\"", "\"24-02-29 (local)\"", "\"2024-02-29 PST\"", "\"2024-02-29 01:02:03.5PST\"", "\"2024-02-29 01:02:03Europe/Berlin\"", "\"2024-02-29 01:02:03no zone\"", "\"1_000L\"", "\"25000000000000000000\"",
            // addresses
            "\"1.2.3.4\"", "\"255.255.255.255\"", "\"0.0.0.0\"", "\"..1.2.3.4..\"", "\"1.2.3\"", "\"1.2.3.4.5\"", "\"256.1.1.1\"", "\"1.-2.3.4\"", "\".-1.2.3.4\"", "\"1..2.3\"",
            // longer than the buffer of an instant
            "\"" + "1".repeat(200) + "\"", "\"" + "x".repeat(3_000) + "\""
    };

    @Test
    public void testBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            for (String path : new String[]{null, "", "$", "$.a", ".a", "[0]", "$.b[1].c", "a", "$.x~y", "$..a", "$.a[", "\u20ac"}) {
                bindVariableService.clear();
                bindVariableService.setStr(0, path);
                bindVariableService.setVarchar(1, path == null ? null : new Utf8String(path));
                bindVariableService.setStr(2, "{\"a\": 5}");
                compare("json_extract(v, $1), json_extract(s, $2), json_extract(v, $2)::INT, json_extract($3, $1)::DOUBLE");
            }
        });
    }

    @Test
    public void testColumns() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            for (String path : new String[]{"$.a", "$.b[1].c", "", "[1]"}) {
                compareTypes("json_extract(v, '" + path + "')");
            }
            compareTypes("json_extract(s, '$.a')");
            compareTypes("json_extract('{\"a\": \"2024-02-29\"}', '$.a')");
            compareTypes("json_extract(v, NULL)");
            compareTypes("json_extract(json_extract(v, '$.b'), '[1].c')");
            compare("json_extract(left(s, 5_000), '$.a'), CASE WHEN n > 20 THEN json_extract(v, '$.a')::INT END");
        });
    }

    /**
     * Java takes the text of a document that is ASCII for ASCII, though an escape spells another character, and reads
     * its bytes as characters when it converts the text to STRING. The engine reads the text.
     */
    @Test
    public void testEscapesBeyondAscii() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT '{\"a\": \"\\u00e9\\ud83d\\ude00\"}'::VARCHAR v, 'x'::STRING s, 1 n)");
            compare("json_extract(v, '$.a')");
            compareWith("json_extract(v, '$.a')::STRING", "'\\ue9\\ud83d\\ude00'");
        });
    }

    /**
     * The parser takes a document that lacks its last brace, but ends with one, unless the byte after it is a brace too.
     * That byte is left from an earlier row in Java, and always a zero in the engine.
     */
    @Test
    public void testMissingBrace() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT '{\"a\": 1, \"b\": {\"c\": 2}'::VARCHAR v, 'x'::STRING s, 1 n)");
            compareWith("json_extract(v, '$.a')", "\"1\"");
            compareWith("json_extract(v, '$.a')::INT", "1");
        });
    }

    @Test
    public void testTextLimit() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 10);
        assertMemoryLeak(() -> {
            createTable();
            compareTypes("json_extract(v, '$.a')");
            compareTypes("json_extract(v, '$')");
        });
    }

    /**
     * Compares the engine with the batch engine's kernels on {@code SELECT <projection> FROM t}.
     */
    private static void compare(String projection) throws Exception {
        new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "t").compare(projection);
    }

    /**
     * Compares the engine with {@code expected}, the value of the only row, where the batch engine's kernel has another.
     */
    private static void compareWith(String projection, String expected) throws Exception {
        final ObjList<ObjList<String>> rows = new ObjList<>();
        rows.add(new ObjList<>(expected));
        new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "t").compare(projection, rows);
    }

    private static void compareTypes(String extraction) throws Exception {
        final StringSink projection = new StringSink();
        projection.put(extraction);
        for (String type : TYPES) {
            projection.put(", ").put(extraction).put("::").put(type);
        }
        compare(projection.toString());
    }

    /**
     * Creates {@code t} with documents that hold each of the values, alone, in an object and in an array, and with
     * documents cut or changed in one character. The byte after a malformed document that ends with a brace decides
     * whether Java takes it, see {@link #testMissingBrace()}. In a VARCHAR column that byte starts the next document, and
     * none starts with a closing brace. It is left from an earlier row after a document that lies in the column's header,
     * after one that the column's last bytes follow, and for any other text: so no short document is cut after a brace, a
     * long one that is well-formed comes last, and the STRING column has no malformed one.
     * No document has an {@link #ASCII_ESCAPE}, on which the engine differs from Java, see
     * {@link #testEscapesBeyondAscii()}.
     */
    private static void createTable() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        execute("CREATE TABLE t (ts TIMESTAMP, v VARCHAR, s STRING, n INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        final ObjList<String> documents = new ObjList<>();
        documents.add(null);
        documents.add("");
        documents.add(" ");
        for (String value : VALUES) {
            documents.add(value);
            documents.add("{\"a\": " + value + ", \"b\": [0, {\"c\":" + value + "}]}");
            documents.add("[" + value + ", " + value + "]");
        }
        final int wellFormed = documents.size();
        while (documents.size() < wellFormed + 150) {
            final StringBuilder document = new StringBuilder("{\"a\": " + VALUES[rnd.nextInt(VALUES.length)] + ", \"b\": [0, {\"c\":" + VALUES[rnd.nextInt(VALUES.length)] + "}]}");
            final int at = 1 + rnd.nextInt(document.length() - 1);
            if (rnd.nextBoolean()) {
                document.setLength(at);
            } else {
                document.setCharAt(at, "{}[],:\"\\ a1\u00e9".charAt(rnd.nextInt(12)));
            }
            if (document.length() <= VarcharTypeDriver.VARCHAR_MAX_BYTES_FULLY_INLINED && document.charAt(document.length() - 1) == '}') {
                continue;
            }
            if (!ASCII_ESCAPE.matcher(document).find()) {
                documents.add(document.toString());
            }
        }
        documents.add("{\"a\": \"" + "x".repeat(SimdJsonParser.SIMDJSON_PADDING) + "\"}");
        try (TableWriter writer = getWriter("t")) {
            for (int i = 0, n = documents.size(); i < n; i++) {
                final String document = documents.getQuick(i);
                final TableWriter.Row row = writer.newRow(i * 1_000L);
                if (document != null) {
                    final Utf8String text = new Utf8String(document);
                    if (i % 40 == 39) {
                        // no UTF-8
                        final byte[] bytes = document.getBytes(StandardCharsets.UTF_8);
                        bytes[bytes.length / 2] = (byte) 0xC3;
                        row.putVarchar(1, new Utf8String(bytes, false));
                    } else {
                        row.putVarchar(1, text);
                    }
                    row.putStr(2, i < wellFormed || i == n - 1 ? document : documents.getQuick(i - wellFormed));
                }
                row.putInt(3, rnd.nextInt(60));
                row.append();
            }
            writer.commit();
        }
    }
}
