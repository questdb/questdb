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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableWriter;
import io.questdb.griffin.batch.NativeProgramWriter;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.engine.TestBinarySequence;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * Compares the encodings and digests of the Rust expression engine with LEGACY's, see
 * {@link NativeExpressionComparison}, over values of every length around the blocks the kernels compute at once.
 */
public class NativeEncodingExpressionTest extends AbstractCairoTest {
    private static final String COLUMNS = "v, s, b, e, f, n";

    @Test
    public void testDigests() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TestUtils.generateRandom(LOG));
            compare("md5(v), md5(s), md5(b)");
            compare("sha1(v), sha1(s), sha1(b)");
            compare("sha256(v), sha256(s), sha256(b)");
            compare("md5('abc'), sha1(''), sha256(NULL::VARCHAR), md5(left(s, n)), CASE WHEN n > 2 THEN sha1(v) END");
            bindVariableService.clear();
            bindVariableService.setStr(0, "\u20ac");
            bindVariableService.setVarchar(1, null);
            compare("md5($1), sha256($2)");
        });
    }

    @Test
    public void testFromBase64() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TestUtils.generateRandom(LOG));
            compare("from_base64(e), from_base64(f)");
            compare("from_base64(s), from_base64(v), from_base64('YWJj'), from_base64(NULL::STRING)");
            compare("from_base64('YWJj='), from_base64('YWJjZ'), from_base64('a\u00e9=='), from_base64('')");
        });
    }

    @Test
    public void testToBase64() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TestUtils.generateRandom(LOG));
            compare("base64(b, 1), base64(b, 23), base64(b, 24), base64(b, 1000), base64(b, 100_000)");
            compare("base64(from_base64(e), 40)");
        });
    }

    @Test
    public void testToBase64WithoutAByte() throws Exception {
        assertMemoryLeak(() -> {
            createTable(new Rnd());
            compareFailure("base64(b, 0)");
        });
    }

    /** Compares the engine with the batch engine's kernels on {@code SELECT <projection> FROM t}. */
    private static void compare(String projection) throws Exception {
        new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "t").compare(projection);
    }

    /** As {@link #compare}, for a statement that fails as a whole, with the same error at the same position in both. */
    private static void compareFailure(String projection) throws Exception {
        final NativeExpressionComparison comparison = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "t");
        comparison.compare(projection);
        Assert.assertEquals(projection, 1, comparison.failureCount());
    }

    /**
     * Creates {@code t} with values of 0 to 200 bytes, some of thousands and one longer than the server encodes, their
     * encodings, and encodings with an error.
     */
    private static void createTable(Rnd rnd) throws Exception {
        execute("CREATE TABLE t (ts TIMESTAMP, v VARCHAR, s STRING, b BINARY, e VARCHAR, f STRING, n INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        final TestBinarySequence binary = new TestBinarySequence();
        try (TableWriter writer = getWriter("t")) {
            for (int i = 0; i < 260; i++) {
                final TableWriter.Row row = writer.newRow(i * 1_000L);
                row.putInt(6, rnd.nextInt(5));
                if (i != 7) {
                    final byte[] bytes = new byte[i < 200 ? i : i == 200 ? 40_000 : 1_000 + rnd.nextInt(5_000)];
                    for (int k = 0; k < bytes.length; k++) {
                        bytes[k] = rnd.nextByte();
                    }
                    row.putBin(3, binary.of(bytes));
                    final String text = i % 3 == 0 ? rnd.nextString(i) : i % 3 == 1 ? "\u00e9\u20ac\ud83d\ude00".repeat(i / 9) + "x".repeat(i % 9) : new String(bytes, 0, Math.min(3, bytes.length), StandardCharsets.UTF_16LE);
                    row.putVarchar(1, i % 11 == 3 ? new Utf8String(bytes, false) : new Utf8String(text));
                    row.putStr(2, text);
                    final StringBuilder encoded = new StringBuilder(Base64.getEncoder().encodeToString(bytes));
                    if (i % 4 == 3 && !encoded.isEmpty()) {
                        final String[] wrong = {"=", "-", "\u00e9", "\u20ac", " ", "", "A", "\u0100"};
                        final int at = rnd.nextInt(encoded.length());
                        encoded.replace(at, at + 1, wrong[rnd.nextInt(wrong.length)]);
                    } else if (i % 4 == 2) {
                        while (!encoded.isEmpty() && encoded.charAt(encoded.length() - 1) == '=') {
                            encoded.setLength(encoded.length() - 1);
                        }
                    }
                    row.putVarchar(4, new Utf8String(encoded.toString()));
                    row.putStr(5, encoded);
                }
                row.append();
            }
            writer.commit();
        }
    }
}
