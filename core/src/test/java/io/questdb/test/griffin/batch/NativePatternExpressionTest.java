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

import io.questdb.cairo.TableWriter;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;

/**
 * Compares the patterns of the Rust expression engine with LEGACY's, see
 * {@link NativeExpressionComparison}: LIKE, ILIKE and GLOB over texts and patterns made of the same few pieces, so that
 * many match and many nearly do.
 */
public class NativePatternExpressionTest extends AbstractCairoTest {
    private static final String COLUMNS = "v, s, n";
    /**
     * Letters whose other case has another length, or that two letters share: the Kelvin sign, the dotted and dotless i,
     * the sharp s and the three sigmas. Then characters of every length in UTF-8 and UTF-16, and some a pattern gives a
     * meaning to.
     */
    private static final String[] PIECES = {
            "a", "b", "c", "A", "B", "ab", "abc", "ABC", "k", "K", "\u212a", "i", "I", "\u0130", "\u0131", "s", "\u017f", "\u00df",
            "\u1e9e", "\u03a3", "\u03c3", "\u03c2", "\u00e9", "\u00c9", "\u20ac", "\ud83d\ude00", "\ud83d\ude01", "\ud801\udc00",
            "\ud801\udc28", " ", "\n", "\r", ".", "*", "+", "?", "[", "]", "(", ")", "{", "}", "^", "$", "|", "-", "!", "%", "_", "0"
    };

    @Test
    public void testBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            createTable(rnd, 300);
            for (int i = 0; i < 200; i++) {
                final String pattern = i == 0 ? null : i == 1 ? "" : like(rnd);
                bindVariableService.clear();
                bindVariableService.setStr(0, pattern);
                compare("v LIKE $1, s LIKE $1, v ILIKE $1, s ILIKE $1");
            }
        });
    }

    @Test
    public void testConstants() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            createTable(rnd, 300);
            final StringSink projection = new StringSink();
            for (int i = 0; i < 100; i++) {
                projection.clear();
                for (int k = 0; k < 4; k++) {
                    final String pattern = quote(like(rnd));
                    projection.put(k > 0 ? ", " : "").put("v LIKE ").put(pattern).put(", s LIKE ").put(pattern)
                            .put(", v ILIKE ").put(pattern).put(", s ILIKE ").put(pattern);
                }
                compare(projection.toString());
            }
            compare("v LIKE NULL, s ILIKE NULL, v LIKE '', s LIKE '', NULL LIKE 'a', v NOT LIKE 'a%', left(s, n) LIKE 'a%'");
        });
    }

    @Test
    public void testGlob() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            createTable(rnd, 300);
            final String[] tokens = {"*", "?", "**", "[abc]", "[!abc]", "[a-c]", "[!a-c]", "[]a]", "[!]a]", "[a-]", "[-a]", "[", "[]", "[!]", "\\*", "\\", "[\u00e9]", "[\u00e0-\u00ff]", "[c-a]", "]"};
            final StringSink projection = new StringSink();
            final StringSink pattern = new StringSink();
            for (int i = 0; i < 100; i++) {
                projection.clear();
                for (int k = 0; k < 8; k++) {
                    pattern.clear();
                    do {
                        pattern.put(rnd.nextBoolean() ? PIECES[rnd.nextInt(PIECES.length)] : tokens[rnd.nextInt(tokens.length)]);
                    } while (rnd.nextInt(3) != 0);
                    projection.put(k > 0 ? ", " : "").put("glob(").put(rnd.nextBoolean() ? 'v' : 's').put(", ").put(quote(pattern.toString())).put(')');
                }
                compare(projection.toString());
            }
        });
    }

    @Test
    public void testMalformedLikePatterns() throws Exception {
        assertMemoryLeak(() -> {
            createTable(new Rnd(), 10);
            compareFailure("s ILIKE 'a_b\\'");
            bindVariableService.clear();
            bindVariableService.setStr(0, "\u20ac%\\");
            compareFailure("s ILIKE $1");
            compareFailure("v LIKE $1");
        });
    }

    /**
     * Compares the engine with the batch engine's kernels on {@code SELECT <projection> FROM t}.
     */
    private static void compare(String projection) throws Exception {
        new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "t").compare(projection);
    }

    /**
     * As {@link #compare}, for a statement that fails as a whole, with the same error at the same position in both.
     */
    private static void compareFailure(String projection) throws Exception {
        final NativeExpressionComparison comparison = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "t");
        comparison.compare(projection);
        Assert.assertEquals(projection, 1, comparison.failureCount());
    }

    /**
     * Creates {@code t} with random texts, among them NULL, the empty text and bytes that are no UTF-8.
     */
    private static void createTable(Rnd rnd, int rows) throws Exception {
        execute("CREATE TABLE t (ts TIMESTAMP, v VARCHAR, s STRING, n INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        try (TableWriter writer = getWriter("t")) {
            for (int i = 0; i < rows; i++) {
                final String text = i == 0 ? null : i == 1 ? "" : text(rnd);
                final TableWriter.Row row = writer.newRow(i * 1_000L);
                row.putVarchar(1, text == null ? null : i % 10 == 9 ? malformed(text, rnd) : new Utf8String(text));
                row.putStr(2, text != null && i % 10 == 8 ? text + (rnd.nextBoolean() ? "\ud83d" : "\ude00a") : text);
                row.putInt(3, rnd.nextInt(4));
                row.append();
            }
            writer.commit();
        }
    }

    private static String like(Rnd rnd) {
        final StringSink sink = new StringSink();
        do {
            switch (rnd.nextInt(6)) {
                case 0 -> sink.put('%');
                case 1 -> sink.put('_');
                case 2 -> sink.put('\\').put(PIECES[rnd.nextInt(PIECES.length)]);
                default -> sink.put(PIECES[rnd.nextInt(PIECES.length)]);
            }
        } while (rnd.nextInt(4) != 0);
        return sink.toString();
    }

    private static Utf8String malformed(String text, Rnd rnd) {
        final byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        bytes[rnd.nextInt(bytes.length)] = (byte) (0x80 + rnd.nextInt(0x80));
        return new Utf8String(bytes, false);
    }

    private static String quote(String text) {
        return "'" + text.replace("'", "''") + "'";
    }

    private static String text(Rnd rnd) {
        final StringSink sink = new StringSink();
        final int limit = rnd.nextInt(8) == 0 ? 40 : 6;
        for (int i = 0, n = 1 + rnd.nextInt(limit); i < n; i++) {
            sink.put(PIECES[rnd.nextInt(PIECES.length)]);
        }
        return sink.toString();
    }
}
