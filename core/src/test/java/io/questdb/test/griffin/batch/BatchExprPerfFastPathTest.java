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
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.datetime.nanotime.Nanos;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * End-to-end SQL regression tests exercising the four extreme-performance expression
 * fast paths and their boundary/fallback edge cases on the BATCH engine:
 * <ol>
 *     <li>Contiguous batch-buffer substring search for LIKE, ILIKE, GLOB, and regex required literals
 *         across native VARCHAR, Parquet VARCHAR_SLICE, and STRING columns.</li>
 *     <li>Once-per-batch time bucketing, extract, and timezone conversion over monotonic/sorted
 *         timestamps including microsecond/nanosecond precision, pre-1970 dates, NULLs, and DST transitions.</li>
 *     <li>8-lane vectorized ASCII text slices (LEFT, RIGHT, SUBSTRING, TRIM/LTRIM/RTRIM, NULLIF)
 *         with mixed UTF-8, NULL, empty, and negative-bound fallbacks.</li>
 *     <li>Specialized 1D stored-entry array fast paths (reductions, dot product, arithmetic,
 *         subscript, equality, cumulative sum) including NaN, Infinity, compensated sum, and 2D fallback.</li>
 * </ol>
 */
public class BatchExprPerfFastPathTest extends AbstractCairoTest {

    @Test
    public void testBufferSubstringSearchNativeAndParquet() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, v VARCHAR, s STRING, flag BOOLEAN, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final String[] samples = {
                    null,
                    "",
                    "a",
                    "needle",
                    "xxneedle",
                    "abcdefghij_boundary_ab",
                    "cd_next_row_must_not_match_abcd",
                    "prefix_0123456789_alpha_beta_suffix",
                    "PREFIX_0123456789_ALPHA_BETA_SUFFIX",
                    "caf\u00e9_\u20ac_\ud83d\ude00_needle_end",
                    "kelvin_\u212a_dotted_\u0130_end_long_text",
                    "   spaced_alpha_mid_beta_end   ",
                    "ab",
                    "cd"
            };
            final long day1 = 1_704_067_200_000_000L; // 2024-01-01
            final long day2 = day1 + 86_400_000_000L; // 2024-01-02 (kept native while day1 converts to Parquet)
            final String[] vRawRows = new String[1_200];
            final boolean[] vInvalidUtf8 = new boolean[1_200];
            final String[] sRows = new String[1_200];
            final boolean[] flagRows = new boolean[1_200];
            try (TableWriter writer = getWriter("t")) {
                for (int part = 0; part < 2; part++) {
                    final long baseTs = part == 0 ? day1 : day2;
                    for (int i = 0; i < 600; i++) {
                        final int id = part * 600 + i;
                        final TableWriter.Row row = writer.newRow(baseTs + i * 1_000L);
                        row.putInt(0, id);
                        if (i % 41 == 0) {
                            // Invalid UTF-8 bytes containing ASCII literal "needle"
                            final String rawPrefix = "bad_needle_" + i + "_";
                            final byte[] invalid = rawPrefix.getBytes(StandardCharsets.UTF_8);
                            final byte[] withBad = new byte[invalid.length + 2];
                            System.arraycopy(invalid, 0, withBad, 0, invalid.length);
                            withBad[invalid.length] = (byte) 0xFF;
                            withBad[invalid.length + 1] = (byte) 0xFE;
                            row.putVarchar(1, new Utf8String(withBad, false));
                            final String validStr = "valid_str_" + i + "_needle_tail";
                            row.putStr(2, validStr);
                            vRawRows[id] = rawPrefix;
                            vInvalidUtf8[id] = true;
                            sRows[id] = validStr;
                        } else {
                            final String text = samples[i % samples.length];
                            final String full = text == null ? null : (i % 5 == 0 ? text : text + "_" + i);
                            row.putVarchar(1, full == null ? null : new Utf8String(full));
                            row.putStr(2, full);
                            vRawRows[id] = full;
                            vInvalidUtf8[id] = false;
                            sRows[id] = full;
                        }
                        final boolean flag = i % 3 == 0;
                        row.putBool(3, flag);
                        flagRows[id] = flag;
                        row.append();
                    }
                }
                writer.commit();
            }
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02T00:00:00.000000Z'");

            // Single-literal contains, boundary-crossing trap ('%abcd%'), multi-segment, NOT LIKE
            assertBatchCursor(
                    "SELECT id, v LIKE '%needle%', s LIKE '%needle%', v LIKE '%abcd%', s LIKE '%abcd%', v LIKE '%alpha%beta%', s LIKE '%alpha%beta%', v NOT LIKE '%needle%' FROM t ORDER BY id",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int id = 0; id < 1_200; id++) {
                            Assert.assertTrue(cursor.hasNext());
                            final String v = vRawRows[id];
                            final String s = sRows[id];
                            Assert.assertEquals(id, r.getInt(0));
                            Assert.assertEquals(contains(v, "needle"), r.getBool(1));
                            Assert.assertEquals(contains(s, "needle"), r.getBool(2));
                            Assert.assertEquals(contains(v, "abcd"), r.getBool(3));
                            Assert.assertEquals(contains(s, "abcd"), r.getBool(4));
                            Assert.assertEquals(containsTwo(v, "alpha", "beta"), r.getBool(5));
                            Assert.assertEquals(containsTwo(s, "alpha", "beta"), r.getBool(6));
                            Assert.assertEquals(!contains(v, "needle"), r.getBool(7));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );

            // Case-insensitive ILIKE including Kelvin sign (U+212A) and dotted I (U+0130)
            assertBatchCursor(
                    "SELECT id, v ILIKE '%needle%', s ILIKE '%needle%', v ILIKE '%alpha%beta%', v ILIKE '%k%', s ILIKE '%k%', v ILIKE '%i%', s ILIKE '%i%' FROM t ORDER BY id",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int id = 0; id < 1_200; id++) {
                            Assert.assertTrue(cursor.hasNext());
                            final String vLow = vRawRows[id] == null ? null : vRawRows[id].toLowerCase(Locale.ROOT);
                            final String sLow = sRows[id] == null ? null : sRows[id].toLowerCase(Locale.ROOT);
                            Assert.assertEquals(id, r.getInt(0));
                            Assert.assertEquals(contains(vLow, "needle"), r.getBool(1));
                            Assert.assertEquals(contains(sLow, "needle"), r.getBool(2));
                            Assert.assertEquals(containsTwo(vLow, "alpha", "beta"), r.getBool(3));
                            Assert.assertEquals(contains(vLow, "k"), r.getBool(4));
                            Assert.assertEquals(contains(sLow, "k"), r.getBool(5));
                            Assert.assertEquals(contains(vLow, "i"), r.getBool(6));
                            Assert.assertEquals(contains(sLow, "i"), r.getBool(7));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );

            // GLOB substring & multi-segment
            assertBatchCursor(
                    "SELECT id, glob(v, '*needle*'), glob(s, '*needle*'), glob(v, '*alpha*beta*'), glob(v, '*abcd*') FROM t ORDER BY id",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int id = 0; id < 1_200; id++) {
                            Assert.assertTrue(cursor.hasNext());
                            final String v = vRawRows[id];
                            final String s = sRows[id];
                            Assert.assertEquals(id, r.getInt(0));
                            Assert.assertEquals(contains(v, "needle"), r.getBool(1));
                            Assert.assertEquals(contains(s, "needle"), r.getBool(2));
                            Assert.assertEquals(containsTwo(v, "alpha", "beta"), r.getBool(3));
                            Assert.assertEquals(contains(v, "abcd"), r.getBool(4));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );

            // Regex with required literal (case-sensitive, case-insensitive, anchored, lookahead fallback, >32 char sequence & mixed-fold >32B)
            final Pattern pNeedle = Pattern.compile(".*needle.*");
            final Pattern pAlphaBetaI = Pattern.compile("(?i).*alpha.*beta.*");
            final Pattern pPrefixBeta = Pattern.compile("^prefix.*beta.*$");
            final Pattern pAbcd = Pattern.compile(".*abcd.*");
            final Pattern pAlphaLookahead = Pattern.compile(".*alpha(?!_zzz).*");
            final Pattern pLong1 = Pattern.compile("(?:a{32}b|a)z");
            final Pattern pLong2 = Pattern.compile("(?:.*a{32}b|a)z");
            assertBatchCursor(
                    "SELECT id, v ~ '.*needle.*', s ~ '.*needle.*', v !~ '.*needle.*', v ~ '(?i).*alpha.*beta.*', v ~ '^prefix.*beta.*$', v ~ '.*abcd.*', v ~ '.*alpha(?!_zzz).*', v ~ '(?:a{32}b|a)z', v !~ '(?:.*a{32}b|a)z' FROM t ORDER BY id",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int id = 0; id < 1_200; id++) {
                            Assert.assertTrue(cursor.hasNext());
                            final String v = vInvalidUtf8[id] ? null : vRawRows[id];
                            final String s = sRows[id];
                            Assert.assertEquals(id, r.getInt(0));
                            Assert.assertEquals(regexFind(v, pNeedle), r.getBool(1));
                            Assert.assertEquals(regexFind(s, pNeedle), r.getBool(2));
                            Assert.assertEquals(!regexFind(v, pNeedle), r.getBool(3));
                            Assert.assertEquals(regexFind(v, pAlphaBetaI), r.getBool(4));
                            Assert.assertEquals(regexFind(v, pPrefixBeta), r.getBool(5));
                            Assert.assertEquals(regexFind(v, pAbcd), r.getBool(6));
                            Assert.assertEquals(regexFind(v, pAlphaLookahead), r.getBool(7));
                            Assert.assertEquals(regexFind(v, pLong1), r.getBool(8));
                            Assert.assertEquals(!regexFind(v, pLong2), r.getBool(9));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );

            // Filtered / sparse selection (WHERE flag) + CASE WHEN
            assertBatchCursor(
                    "SELECT id, v LIKE '%needle%', s LIKE '%alpha%beta%', v ~ '.*needle.*', CASE WHEN flag THEN v LIKE '%abcd%' ELSE s ILIKE '%alpha%' END FROM t WHERE flag ORDER BY id",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int id = 0; id < 1_200; id++) {
                            if (!flagRows[id]) {
                                continue;
                            }
                            Assert.assertTrue(cursor.hasNext());
                            final String vRaw = vRawRows[id];
                            final String vValid = vInvalidUtf8[id] ? null : vRaw;
                            final String s = sRows[id];
                            Assert.assertEquals(id, r.getInt(0));
                            Assert.assertEquals(contains(vRaw, "needle"), r.getBool(1));
                            Assert.assertEquals(containsTwo(s, "alpha", "beta"), r.getBool(2));
                            Assert.assertEquals(regexFind(vValid, pNeedle), r.getBool(3));
                            Assert.assertEquals(contains(vRaw, "abcd"), r.getBool(4));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );
        });
    }

    @Test
    public void testOneDimensionalArrayFastPathsAndFallback() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE arr_t (id INT, a DOUBLE[], b DOUBLE[], m DOUBLE[][], flag BOOLEAN)");
            execute("""
                    INSERT INTO arr_t VALUES
                        (1, ARRAY[1.0, 2.0, 3.0, 4.0], ARRAY[10.0, 20.0, 30.0, 40.0], ARRAY[[1.0, 2.0], [3.0, 4.0]], true),
                        (2, ARRAY[1e16, 1.0, -1e16], ARRAY[2.0, 3.0, 4.0], ARRAY[[5.0, 6.0], [7.0, 8.0]], false),
                        (3, ARRAY[NULL, 5.0, NULL, -2.5], ARRAY[1.0, NULL, 3.0, 4.0], ARRAY[[NULL, 1.0], [2.0, NULL]], true),
                        (4, ARRAY[]::DOUBLE[], ARRAY[]::DOUBLE[], ARRAY[[0.0]], true),
                        (5, NULL, ARRAY[1.0, 2.0], NULL, true),
                        (6, ARRAY[1.0, 2.0], NULL, ARRAY[[1.0]], false),
                        (7, ARRAY[-0.0, 0.0, 1.5, -1.5, 2.5, 3.5, 4.5, 5.5, 6.5], ARRAY[1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0], ARRAY[[1.0, 2.0, 3.0]], true),
                        (8, ARRAY[1.0, 2.0, 3.0, 4.0], ARRAY[1.0, 2.0, 3.0, 4.0], ARRAY[[1.0, 2.0], [3.0, 4.0]], true)""");

            final double[][] aRows = {
                    {1.0, 2.0, 3.0, 4.0},
                    {1e16, 1.0, -1e16},
                    {Double.NaN, 5.0, Double.NaN, -2.5},
                    {},
                    null,
                    {1.0, 2.0},
                    {-0.0, 0.0, 1.5, -1.5, 2.5, 3.5, 4.5, 5.5, 6.5},
                    {1.0, 2.0, 3.0, 4.0}
            };
            final double[][] bRows = {
                    {10.0, 20.0, 30.0, 40.0},
                    {2.0, 3.0, 4.0},
                    {1.0, Double.NaN, 3.0, 4.0},
                    {},
                    {1.0, 2.0},
                    null,
                    {1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0},
                    {1.0, 2.0, 3.0, 4.0}
            };
            final double[][][] mRows = {
                    {{1.0, 2.0}, {3.0, 4.0}},
                    {{5.0, 6.0}, {7.0, 8.0}},
                    {{Double.NaN, 1.0}, {2.0, Double.NaN}},
                    {{0.0}},
                    null,
                    {{1.0}},
                    {{1.0, 2.0, 3.0}},
                    {{1.0, 2.0}, {3.0, 4.0}}
            };
            final boolean[] flags = {true, false, true, true, true, false, true, true};
            final int arr1d = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);

            // Add more rows via table writer including +/-Infinity, NaN, and varying 1D lengths
            execute("CREATE TABLE arr_bulk (id INT, a DOUBLE[], b DOUBLE[])");
            execute("""
                    INSERT INTO arr_bulk
                    SELECT
                        x::INT,
                        ARRAY[x::DOUBLE, (x + 1)::DOUBLE, (x * 0.5)::DOUBLE, (x - 2)::DOUBLE, (x * 0.25)::DOUBLE],
                        ARRAY[(x % 7)::DOUBLE, 1.0, -1.0, 2.5, (x % 3)::DOUBLE]
                    FROM long_sequence(256)""");

            // 1D reductions + compensated sum + 2D fallback + non-contiguous strided 1D slice m[1:, 2]
            assertBatchCursor(
                    "SELECT id, array_sum(a), array_avg(a), array_max(a), array_min(a), array_count(a), array_sum(m), array_max(m), array_sum(m[1:, 2]), array_avg(m[1:, 2]) FROM arr_t ORDER BY id",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int idx = 0; idx < 8; idx++) {
                            Assert.assertTrue(cursor.hasNext());
                            final double[] a = aRows[idx];
                            final double[] mFlat = flatten2d(mRows[idx]);
                            final double[] mCol2 = sliceCol2(mRows[idx]);
                            Assert.assertEquals(idx + 1, r.getInt(0));
                            assertDoubleEq(arraySumKahan(a), r.getDouble(1), 0.0);
                            assertDoubleEq(arrayAvg(a), r.getDouble(2), 0.0);
                            assertDoubleEq(arrayMax(a), r.getDouble(3), 0.0);
                            assertDoubleEq(arrayMin(a), r.getDouble(4), 0.0);
                            Assert.assertEquals(arrayCount(a), r.getInt(5));
                            assertDoubleEq(arraySumKahan(mFlat), r.getDouble(6), 0.0);
                            assertDoubleEq(arrayMax(mFlat), r.getDouble(7), 0.0);
                            assertDoubleEq(arraySumKahan(mCol2), r.getDouble(8), 0.0);
                            assertDoubleEq(arrayAvg(mCol2), r.getDouble(9), 0.0);
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );

            // 1D unary neg, cum_sum, round, sort (desc/nulls_first), subscript, equality
            assertBatchCursor(
                    "SELECT id, -a, array_cum_sum(a), round(a, 1), array_sort(a, true, true), array_sort(a, true, false), a[1], a[2], a[-1], a[99], a = b, a != b FROM arr_t ORDER BY id",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int idx = 0; idx < 8; idx++) {
                            Assert.assertTrue(cursor.hasNext());
                            final double[] a = aRows[idx];
                            final double[] b = bRows[idx];
                            Assert.assertEquals(idx + 1, r.getInt(0));
                            assertDoubleArrayEq(arrayNeg(a), r.getArray(1, arr1d), 0.0);
                            assertDoubleArrayEq(arrayCumSum(a), r.getArray(2, arr1d), 0.0);
                            assertDoubleArrayEq(arrayRound(a, 1), r.getArray(3, arr1d), 0.0);
                            assertDoubleArrayEq(arraySortDesc(a, true), r.getArray(4, arr1d), 0.0);
                            assertDoubleArrayEq(arraySortDesc(a, false), r.getArray(5, arr1d), 0.0);
                            assertDoubleEq(arraySubscript(a, 1), r.getDouble(6), 0.0);
                            assertDoubleEq(arraySubscript(a, 2), r.getDouble(7), 0.0);
                            assertDoubleEq(arraySubscript(a, -1), r.getDouble(8), 0.0);
                            assertDoubleEq(arraySubscript(a, 99), r.getDouble(9), 0.0);
                            final boolean eq = arrayEquals(a, b);
                            Assert.assertEquals(eq, r.getBool(10));
                            Assert.assertEquals(!eq, r.getBool(11));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );

            // 1D binary arithmetic, scalar-array arithmetic, and dot_product on matching lengths and NULLs
            assertBatchCursor(
                    "SELECT id, a + b, a - b, a * b, a / b, a + 2.5, 2.5 - a, dot_product(a, b) FROM arr_t ORDER BY id",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int idx = 0; idx < 8; idx++) {
                            Assert.assertTrue(cursor.hasNext());
                            final double[] a = aRows[idx];
                            final double[] b = bRows[idx];
                            Assert.assertEquals(idx + 1, r.getInt(0));
                            assertDoubleArrayEq(arrayBinary(a, b, '+'), r.getArray(1, arr1d), 0.0);
                            assertDoubleArrayEq(arrayBinary(a, b, '-'), r.getArray(2, arr1d), 0.0);
                            assertDoubleArrayEq(arrayBinary(a, b, '*'), r.getArray(3, arr1d), 0.0);
                            assertDoubleArrayEq(arrayBinary(a, b, '/'), r.getArray(4, arr1d), 1e-12);
                            assertDoubleArrayEq(arrayAddScalar(a, 2.5), r.getArray(5, arr1d), 0.0);
                            assertDoubleArrayEq(scalarSubArray(2.5, a), r.getArray(6, arr1d), 0.0);
                            assertDoubleEq(dotProduct(a, b), r.getDouble(7), 0.0);
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );

            // Filtered / sparse selection
            assertBatchCursor(
                    "SELECT id, array_sum(a), array_avg(a), -a, a[1] FROM arr_t WHERE flag ORDER BY id",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int idx = 0; idx < 8; idx++) {
                            if (!flags[idx]) {
                                continue;
                            }
                            Assert.assertTrue(cursor.hasNext());
                            final double[] a = aRows[idx];
                            Assert.assertEquals(idx + 1, r.getInt(0));
                            assertDoubleEq(arraySumKahan(a), r.getDouble(1), 0.0);
                            assertDoubleEq(arrayAvg(a), r.getDouble(2), 0.0);
                            assertDoubleArrayEq(arrayNeg(a), r.getArray(3, arr1d), 0.0);
                            assertDoubleEq(arraySubscript(a, 1), r.getDouble(4), 0.0);
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );

            // Multi-chunk 256-row 1D column
            assertBatchCursor(
                    "SELECT id, array_sum(a), array_avg(a), array_max(a), array_min(a), array_count(a), dot_product(a, b), a + b, -a, a[3], a = b FROM arr_bulk ORDER BY id",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int x = 1; x <= 256; x++) {
                            Assert.assertTrue(cursor.hasNext());
                            final double[] a = {x, x + 1, x * 0.5, x - 2, x * 0.25};
                            final double[] b = {x % 7, 1.0, -1.0, 2.5, x % 3};
                            Assert.assertEquals(x, r.getInt(0));
                            assertDoubleEq(arraySumKahan(a), r.getDouble(1), 0.0);
                            assertDoubleEq(arrayAvg(a), r.getDouble(2), 1e-12);
                            assertDoubleEq(arrayMax(a), r.getDouble(3), 0.0);
                            assertDoubleEq(arrayMin(a), r.getDouble(4), 0.0);
                            Assert.assertEquals(5, r.getInt(5));
                            assertDoubleEq(dotProduct(a, b), r.getDouble(6), 0.0);
                            assertDoubleArrayEq(arrayBinary(a, b, '+'), r.getArray(7, arr1d), 0.0);
                            assertDoubleArrayEq(arrayNeg(a), r.getArray(8, arr1d), 0.0);
                            assertDoubleEq(a[2], r.getDouble(9), 0.0);
                            Assert.assertEquals(arrayEquals(a, b), r.getBool(10));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );
        });
    }

    @Test
    public void testSortedTimeBucketingExtractAndDstGuards() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Monotonic/sorted microsecond table staying within a single hour (fast path hit)
            //    and spanning multiple hours, plus pre-1970 timestamps and NULLs.
            execute("CREATE TABLE ts_sorted (id INT, ts TIMESTAMP, tns TIMESTAMP_NS, nullable_ts TIMESTAMP, pre70 TIMESTAMP, dst_ny TIMESTAMP, dst_eu TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final long baseUs = 1_710_046_800_000_000L; // 2024-03-10T05:00:00Z (America/New_York spring forward at 07:00Z)
            final long euDstUs = 1_711_843_200_000_000L; // 2024-03-31T00:00:00Z (Europe/Berlin spring forward at 01:00Z)
            final long fallBackUs = 1_730_610_000_000_000L; // 2024-11-03T05:00:00Z (America/New_York fall back at 06:00Z)
            final long pre1970Us = -86_400_000_000L * 400; // 1968-11-27 (negative timestamps!)
            final long[] tsRows = new long[512];
            final long[] tnsRows = new long[512];
            final long[] nullableTsRows = new long[512];
            final long[] pre70Rows = new long[512];
            final long[] dstNyRows = new long[512];
            final long[] dstEuRows = new long[512];
            try (TableWriter writer = getWriter("ts_sorted")) {
                for (int i = 0; i < 512; i++) {
                    // Keep first 256 rows inside ONE single hour, next 256 spanning hours/DST!
                    final long ts = baseUs + (i < 256 ? i * 1_000_000L : 3_600_000_000L + (i - 256) * 20_000_000L);
                    final long tns = ts * 1_000L + (i % 997);
                    final long nullableTs = i == 128 ? Numbers.LONG_NULL : ts;
                    final long pre70 = pre1970Us + i * 1_000_000L;
                    final long dstNy = i < 256 ? baseUs + i * 30_000_000L : fallBackUs + (i - 256) * 30_000_000L;
                    final long dstEu = euDstUs + i * 30_000_000L;
                    tsRows[i] = ts;
                    tnsRows[i] = tns;
                    nullableTsRows[i] = nullableTs;
                    pre70Rows[i] = pre70;
                    dstNyRows[i] = dstNy;
                    dstEuRows[i] = dstEu;

                    final TableWriter.Row row = writer.newRow(ts);
                    row.putInt(0, i);
                    row.putTimestamp(2, tns);
                    row.putTimestamp(3, nullableTs);
                    row.putTimestamp(4, pre70);
                    // straddles spring-forward (i < 256) and fall-back (i >= 256)
                    row.putTimestamp(5, dstNy);
                    row.putTimestamp(6, dstEu);
                    row.append();
                }
                writer.commit();
            }

            final TimestampDriver usDriver = MicrosTimestampDriver.INSTANCE;
            final TimestampDriver nsDriver = NanosTimestampDriver.INSTANCE;
            final TimeZoneRules nyUs = zoneRules("America/New_York", usDriver);
            final TimeZoneRules euUs = zoneRules("Europe/Berlin", usDriver);
            final TimeZoneRules euNs = zoneRules("Europe/Berlin", nsDriver);
            final long origin2024Us = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");

            // Single-bucket fast path (first 256 rows all inside 05:00..05:05Z)
            assertBatchCursor(
                    """
                            SELECT id,
                                date_trunc('hour', ts), date_trunc('day', ts), date_trunc('week', ts),
                                date_trunc('month', ts), date_trunc('quarter', ts), date_trunc('year', ts),
                                timestamp_floor('15m', ts), timestamp_floor('1h', ts), timestamp_floor('1d', ts),
                                extract(year FROM ts), extract(month FROM ts), extract(day FROM ts),
                                extract(hour FROM ts), extract(minute FROM ts), extract(doy FROM ts),
                                extract(dow FROM ts), extract(isodow FROM ts), extract(week FROM ts),
                                extract(quarter FROM ts), extract(century FROM ts), extract(decade FROM ts),
                                to_timezone(ts, 'America/New_York'), to_utc(ts, 'America/New_York'),
                                timestamp_floor('1d', ts, '2024-01-01T00:00:00.000000Z'::TIMESTAMP, '00:00', 'America/New_York')
                            FROM ts_sorted WHERE id < 256 ORDER BY id""",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int i = 0; i < 256; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            final long ts = tsRows[i];
                            Assert.assertEquals(i, r.getInt(0));
                            Assert.assertEquals(Micros.floorHH(ts), r.getTimestamp(1));
                            Assert.assertEquals(Micros.floorDD(ts), r.getTimestamp(2));
                            Assert.assertEquals(Micros.floorWW(ts), r.getTimestamp(3));
                            Assert.assertEquals(Micros.floorMM(ts), r.getTimestamp(4));
                            Assert.assertEquals(Micros.floorQuarter(ts), r.getTimestamp(5));
                            Assert.assertEquals(Micros.floorYYYY(ts), r.getTimestamp(6));
                            Assert.assertEquals(Micros.floorMI(ts, 15), r.getTimestamp(7));
                            Assert.assertEquals(Micros.floorHH(ts, 1), r.getTimestamp(8));
                            Assert.assertEquals(Micros.floorDD(ts, 1), r.getTimestamp(9));
                            Assert.assertEquals(usDriver.getYear(ts), r.getInt(10));
                            Assert.assertEquals(usDriver.getMonthOfYear(ts), r.getInt(11));
                            Assert.assertEquals(usDriver.getDayOfMonth(ts), r.getInt(12));
                            Assert.assertEquals(usDriver.getHourOfDay(ts), r.getInt(13));
                            Assert.assertEquals(usDriver.getMinuteOfHour(ts), r.getInt(14));
                            Assert.assertEquals(usDriver.getDoy(ts), r.getInt(15));
                            Assert.assertEquals(usDriver.getDow(ts), r.getInt(16));
                            Assert.assertEquals(usDriver.getDayOfWeek(ts), r.getInt(17));
                            Assert.assertEquals(usDriver.getWeek(ts), r.getInt(18));
                            Assert.assertEquals(usDriver.getQuarter(ts), r.getInt(19));
                            Assert.assertEquals(usDriver.getCentury(ts), r.getInt(20));
                            Assert.assertEquals(usDriver.getDecade(ts), r.getInt(21));
                            Assert.assertEquals(ts + nyUs.getOffset(ts), r.getTimestamp(22));
                            Assert.assertEquals(ts - nyUs.getLocalOffset(ts), r.getTimestamp(23));
                            Assert.assertEquals(floorDayWithTz(ts, nyUs, origin2024Us), r.getTimestamp(24));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );

            // Nanosecond precision single-bucket + multi-bucket
            assertBatchCursor(
                    """
                            SELECT id,
                                date_trunc('hour', tns), date_trunc('day', tns), date_trunc('month', tns),
                                timestamp_floor('1h', tns), extract(year FROM tns), extract(hour FROM tns),
                                to_timezone(tns, 'Europe/Berlin'), to_utc(tns, 'Europe/Berlin')
                            FROM ts_sorted ORDER BY id""",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int i = 0; i < 512; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            final long tns = tnsRows[i];
                            Assert.assertEquals(i, r.getInt(0));
                            Assert.assertEquals(Nanos.floorHH(tns), r.getTimestamp(1));
                            Assert.assertEquals(Nanos.floorDD(tns), r.getTimestamp(2));
                            Assert.assertEquals(Nanos.floorMM(tns), r.getTimestamp(3));
                            Assert.assertEquals(Nanos.floorHH(tns, 1), r.getTimestamp(4));
                            Assert.assertEquals(nsDriver.getYear(tns), r.getInt(5));
                            Assert.assertEquals(nsDriver.getHourOfDay(tns), r.getInt(6));
                            Assert.assertEquals(tns + euNs.getOffset(tns), r.getTimestamp(7));
                            Assert.assertEquals(tns - euNs.getLocalOffset(tns), r.getTimestamp(8));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );

            // Mixed NULL in middle of sorted batch (must NOT fast-path away the NULL!)
            assertBatchCursor(
                    """
                            SELECT id,
                                date_trunc('hour', nullable_ts), date_trunc('day', nullable_ts),
                                extract(year FROM nullable_ts), extract(hour FROM nullable_ts),
                                to_timezone(nullable_ts, 'America/New_York')
                            FROM ts_sorted ORDER BY id""",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int i = 0; i < 512; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            final long ts = nullableTsRows[i];
                            Assert.assertEquals(i, r.getInt(0));
                            if (ts == Numbers.LONG_NULL) {
                                Assert.assertEquals(Numbers.LONG_NULL, r.getTimestamp(1));
                                Assert.assertEquals(Numbers.LONG_NULL, r.getTimestamp(2));
                                Assert.assertEquals(Numbers.INT_NULL, r.getInt(3));
                                Assert.assertEquals(Numbers.INT_NULL, r.getInt(4));
                                Assert.assertEquals(Numbers.LONG_NULL, r.getTimestamp(5));
                            } else {
                                Assert.assertEquals(Micros.floorHH(ts), r.getTimestamp(1));
                                Assert.assertEquals(Micros.floorDD(ts), r.getTimestamp(2));
                                Assert.assertEquals(usDriver.getYear(ts), r.getInt(3));
                                Assert.assertEquals(usDriver.getHourOfDay(ts), r.getInt(4));
                                Assert.assertEquals(ts + nyUs.getOffset(ts), r.getTimestamp(5));
                            }
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );

            // Pre-1970 negative timestamps (including ISO week & quarter/year)
            assertBatchCursor(
                    """
                            SELECT id,
                                date_trunc('hour', pre70), date_trunc('day', pre70), date_trunc('week', pre70),
                                date_trunc('month', pre70), date_trunc('year', pre70),
                                extract(year FROM pre70), extract(week FROM pre70), extract(doy FROM pre70),
                                extract(dow FROM pre70), extract(isodow FROM pre70)
                            FROM ts_sorted ORDER BY id""",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int i = 0; i < 512; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            final long ts = pre70Rows[i];
                            Assert.assertEquals(i, r.getInt(0));
                            Assert.assertEquals(Micros.floorHH(ts), r.getTimestamp(1));
                            Assert.assertEquals(Micros.floorDD(ts), r.getTimestamp(2));
                            Assert.assertEquals(Micros.floorWW(ts), r.getTimestamp(3));
                            Assert.assertEquals(Micros.floorMM(ts), r.getTimestamp(4));
                            Assert.assertEquals(Micros.floorYYYY(ts), r.getTimestamp(5));
                            Assert.assertEquals(usDriver.getYear(ts), r.getInt(6));
                            Assert.assertEquals(usDriver.getWeek(ts), r.getInt(7));
                            Assert.assertEquals(usDriver.getDoy(ts), r.getInt(8));
                            Assert.assertEquals(usDriver.getDow(ts), r.getInt(9));
                            Assert.assertEquals(usDriver.getDayOfWeek(ts), r.getInt(10));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );

            // DST spring-forward & fall-back straddling (NY & Berlin)
            assertBatchCursor(
                    """
                            SELECT id,
                                to_timezone(dst_ny, 'America/New_York'), to_utc(dst_ny, 'America/New_York'),
                                timestamp_floor('1h', dst_ny, '2024-01-01T00:00:00.000000Z'::TIMESTAMP, '00:00', 'America/New_York'),
                                timestamp_floor('1d', dst_ny, '2024-01-01T00:00:00.000000Z'::TIMESTAMP, '00:00', 'America/New_York'),
                                to_timezone(dst_eu, 'Europe/Berlin'), to_utc(dst_eu, 'Europe/Berlin'),
                                timestamp_floor('1h', dst_eu, '2024-01-01T00:00:00.000000Z'::TIMESTAMP, '00:00', 'Europe/Berlin')
                            FROM ts_sorted ORDER BY id""",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int i = 0; i < 512; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            final long ny = dstNyRows[i];
                            final long eu = dstEuRows[i];
                            Assert.assertEquals(i, r.getInt(0));
                            Assert.assertEquals(ny + nyUs.getOffset(ny), r.getTimestamp(1));
                            Assert.assertEquals(ny - nyUs.getLocalOffset(ny), r.getTimestamp(2));
                            Assert.assertEquals(floorHourWithTz(ny, nyUs, origin2024Us), r.getTimestamp(3));
                            Assert.assertEquals(floorDayWithTz(ny, nyUs, origin2024Us), r.getTimestamp(4));
                            Assert.assertEquals(eu + euUs.getOffset(eu), r.getTimestamp(5));
                            Assert.assertEquals(eu - euUs.getLocalOffset(eu), r.getTimestamp(6));
                            Assert.assertEquals(floorHourWithTz(eu, euUs, origin2024Us), r.getTimestamp(7));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );

            // GROUP BY date_trunc('hour', ts) (ClickBench-style)
            final TreeMap<Long, long[]> byHour = new TreeMap<>();
            for (int i = 0; i < 512; i++) {
                final long[] stats = byHour.computeIfAbsent(Micros.floorHH(tsRows[i]), k -> new long[2]);
                stats[0]++;
                stats[1] += i;
            }
            assertBatchCursor(
                    "SELECT date_trunc('hour', ts) AS h, count(*), sum(id) FROM ts_sorted GROUP BY date_trunc('hour', ts) ORDER BY h",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (Map.Entry<Long, long[]> e : byHour.entrySet()) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(e.getKey().longValue(), r.getTimestamp(0));
                            Assert.assertEquals(e.getValue()[0], r.getLong(1));
                            Assert.assertEquals(e.getValue()[1], r.getLong(2));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );
        });
    }

    @Test
    public void testVectorizedAsciiSlicesTrimAndNullif() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE txt_t (id INT, v VARCHAR, s STRING, v2 VARCHAR, s2 STRING, flag BOOLEAN)");
            execute("""
                    INSERT INTO txt_t VALUES
                        (1, 'hello_world', 'hello_world', 'hello_world', 'other', true),
                        (2, '  trimmed  ', '  trimmed  ', 'different', '  trimmed  ', true),
                        (3, '   ', '   ', '   ', '   ', false),
                        (4, '', '', '', '', true),
                        (5, NULL, NULL, 'abc', 'abc', true),
                        (6, 'short', 'short', NULL, NULL, false),
                        (7, '  caf\u00e9 \ud83d\ude00  ', '  caf\u00e9 \ud83d\ude00  ', '  caf\u00e9 \ud83d\ude00  ', 'x', true),
                        (8, '0123456789abcdef', '0123456789abcdef', '0123456789abcdef', '0123456789abcdef', true),
                        (9, 'ab', 'ab', 'ac', 'ac', true),
                        (10, '\t\n  ascii_edge  \r', '\t\n  ascii_edge  \r', 'x', 'y', true)""");

            final String[] tv = {"hello_world", "  trimmed  ", "   ", "", null, "short", "  caf\u00e9 \ud83d\ude00  ", "0123456789abcdef", "ab", "\t\n  ascii_edge  \r"};
            final String[] ts = tv;
            final String[] tv2 = {"hello_world", "different", "   ", "", "abc", null, "  caf\u00e9 \ud83d\ude00  ", "0123456789abcdef", "ac", "x"};
            final String[] ts2 = {"other", "  trimmed  ", "   ", "", "abc", null, "x", "0123456789abcdef", "ac", "y"};
            final boolean[] tFlag = {true, true, false, true, true, false, true, true, true, true};

            // Add a 200-row bulk table to exercise full 8-lane chunks + tails
            execute("CREATE TABLE txt_bulk (id INT, v VARCHAR, s STRING, v2 VARCHAR, s2 STRING)");
            execute("""
                    INSERT INTO txt_bulk
                    SELECT
                        x::INT,
                        CASE WHEN x % 17 = 0 THEN NULL
                             WHEN x % 13 = 0 THEN '  caf\u00e9_' || x || '  '
                             ELSE '  val_' || x || '_end  ' END::VARCHAR,
                        CASE WHEN x % 19 = 0 THEN NULL
                             WHEN x % 11 = 0 THEN '  \ud83d\ude00_' || x || '  '
                             ELSE '  val_' || x || '_end  ' END::STRING,
                        CASE WHEN x % 3 = 0 THEN '  val_' || x || '_end  ' ELSE 'other_' || x END::VARCHAR,
                        CASE WHEN x % 4 = 0 THEN '  val_' || x || '_end  ' ELSE 'other_' || x END::STRING
                    FROM long_sequence(200)""");

            assertBatchCursor(
                    "SELECT id, left(v, 4), left(v, 0), left(v, -2), left(v, 50), right(v, 4), right(v, 0), right(v, -2), right(v, 50) FROM txt_t ORDER BY id",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int idx = 0; idx < 10; idx++) {
                            Assert.assertTrue(cursor.hasNext());
                            final String v = tv[idx];
                            Assert.assertEquals(idx + 1, r.getInt(0));
                            Assert.assertEquals(leftVarchar(v, 4), readText(r, metadata, 1));
                            Assert.assertEquals(leftVarchar(v, 0), readText(r, metadata, 2));
                            Assert.assertEquals(leftVarchar(v, -2), readText(r, metadata, 3));
                            Assert.assertEquals(leftVarchar(v, 50), readText(r, metadata, 4));
                            Assert.assertEquals(rightVarchar(v, 4), readText(r, metadata, 5));
                            Assert.assertEquals(rightVarchar(v, 0), readText(r, metadata, 6));
                            Assert.assertEquals(rightVarchar(v, -2), readText(r, metadata, 7));
                            Assert.assertEquals(rightVarchar(v, 50), readText(r, metadata, 8));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );
            assertBatchCursor(
                    "SELECT id, left(s, 4), left(s, 0), left(s, -2), left(s, 50), right(s, 4), right(s, 0), right(s, -2), right(s, 50) FROM txt_t ORDER BY id",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int idx = 0; idx < 10; idx++) {
                            Assert.assertTrue(cursor.hasNext());
                            final String s = ts[idx];
                            Assert.assertEquals(idx + 1, r.getInt(0));
                            Assert.assertEquals(leftStr(s, 4), readText(r, metadata, 1));
                            Assert.assertEquals(leftStr(s, 0), readText(r, metadata, 2));
                            Assert.assertEquals(leftStr(s, -2), readText(r, metadata, 3));
                            Assert.assertEquals(leftStr(s, 50), readText(r, metadata, 4));
                            Assert.assertEquals(rightStr(s, 4), readText(r, metadata, 5));
                            Assert.assertEquals(rightStr(s, 0), readText(r, metadata, 6));
                            Assert.assertEquals(rightStr(s, -2), readText(r, metadata, 7));
                            Assert.assertEquals(rightStr(s, 50), readText(r, metadata, 8));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );
            assertBatchCursor(
                    "SELECT id, substring(v, 2), substring(v, 2, 5), substring(v, -3), substring(v, 1, 0), substring(s, 2), substring(s, 2, 5), substring(s, -3), substring(s, 1, 0) FROM txt_t ORDER BY id",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int idx = 0; idx < 10; idx++) {
                            Assert.assertTrue(cursor.hasNext());
                            final String v = tv[idx];
                            final String s = ts[idx];
                            Assert.assertEquals(idx + 1, r.getInt(0));
                            Assert.assertEquals(substringFromUtf16(v, 2), readText(r, metadata, 1));
                            Assert.assertEquals(substringUtf16(v, 2, 5), readText(r, metadata, 2));
                            Assert.assertEquals(substringFromUtf16(v, -3), readText(r, metadata, 3));
                            Assert.assertEquals(substringUtf16(v, 1, 0), readText(r, metadata, 4));
                            Assert.assertEquals(substringFromUtf16(s, 2), readText(r, metadata, 5));
                            Assert.assertEquals(substringUtf16(s, 2, 5), readText(r, metadata, 6));
                            Assert.assertEquals(substringFromUtf16(s, -3), readText(r, metadata, 7));
                            Assert.assertEquals(substringUtf16(s, 1, 0), readText(r, metadata, 8));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );
            assertBatchCursor(
                    "SELECT id, trim(v), ltrim(v), rtrim(v), trim(s), ltrim(s), rtrim(s), nullif(v, v2), nullif(s, s2) FROM txt_t ORDER BY id",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int idx = 0; idx < 10; idx++) {
                            Assert.assertTrue(cursor.hasNext());
                            final String v = tv[idx];
                            final String s = ts[idx];
                            Assert.assertEquals(idx + 1, r.getInt(0));
                            Assert.assertEquals(trimSpaces(v, true, true), readText(r, metadata, 1));
                            Assert.assertEquals(trimSpaces(v, true, false), readText(r, metadata, 2));
                            Assert.assertEquals(trimSpaces(v, false, true), readText(r, metadata, 3));
                            Assert.assertEquals(trimSpaces(s, true, true), readText(r, metadata, 4));
                            Assert.assertEquals(trimSpaces(s, true, false), readText(r, metadata, 5));
                            Assert.assertEquals(trimSpaces(s, false, true), readText(r, metadata, 6));
                            Assert.assertEquals(nullif(v, tv2[idx]), readText(r, metadata, 7));
                            Assert.assertEquals(nullif(s, ts2[idx]), readText(r, metadata, 8));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );
            assertBatchCursor(
                    "SELECT id, left(v, 5), right(s, 4), trim(v), nullif(v, v2) FROM txt_t WHERE flag ORDER BY id",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int idx = 0; idx < 10; idx++) {
                            if (!tFlag[idx]) {
                                continue;
                            }
                            Assert.assertTrue(cursor.hasNext());
                            final String v = tv[idx];
                            final String s = ts[idx];
                            Assert.assertEquals(idx + 1, r.getInt(0));
                            Assert.assertEquals(leftVarchar(v, 5), readText(r, metadata, 1));
                            Assert.assertEquals(rightStr(s, 4), readText(r, metadata, 2));
                            Assert.assertEquals(trimSpaces(v, true, true), readText(r, metadata, 3));
                            Assert.assertEquals(nullif(v, tv2[idx]), readText(r, metadata, 4));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );
            assertBatchCursor(
                    "SELECT id, left(v, 6), right(v, 5), substring(v, 3, 6), trim(v), ltrim(v), rtrim(v), nullif(v, v2), left(s, 6), right(s, 5), substring(s, 3, 6), trim(s), nullif(s, s2) FROM txt_bulk ORDER BY id",
                    (cursor, metadata) -> {
                        final Record r = cursor.getRecord();
                        for (int x = 1; x <= 200; x++) {
                            Assert.assertTrue(cursor.hasNext());
                            final String v = x % 17 == 0 ? null : (x % 13 == 0 ? "  caf\u00e9_" + x + "  " : "  val_" + x + "_end  ");
                            final String s = x % 19 == 0 ? null : (x % 11 == 0 ? "  \ud83d\ude00_" + x + "  " : "  val_" + x + "_end  ");
                            final String v2 = x % 3 == 0 ? "  val_" + x + "_end  " : "other_" + x;
                            final String s2 = x % 4 == 0 ? "  val_" + x + "_end  " : "other_" + x;
                            Assert.assertEquals(x, r.getInt(0));
                            Assert.assertEquals(leftVarchar(v, 6), readText(r, metadata, 1));
                            Assert.assertEquals(rightVarchar(v, 5), readText(r, metadata, 2));
                            Assert.assertEquals(substringUtf16(v, 3, 6), readText(r, metadata, 3));
                            Assert.assertEquals(trimSpaces(v, true, true), readText(r, metadata, 4));
                            Assert.assertEquals(trimSpaces(v, true, false), readText(r, metadata, 5));
                            Assert.assertEquals(trimSpaces(v, false, true), readText(r, metadata, 6));
                            Assert.assertEquals(nullif(v, v2), readText(r, metadata, 7));
                            Assert.assertEquals(leftStr(s, 6), readText(r, metadata, 8));
                            Assert.assertEquals(rightStr(s, 5), readText(r, metadata, 9));
                            Assert.assertEquals(substringUtf16(s, 3, 6), readText(r, metadata, 10));
                            Assert.assertEquals(trimSpaces(s, true, true), readText(r, metadata, 11));
                            Assert.assertEquals(nullif(s, s2), readText(r, metadata, 12));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
            );
        });
    }

    @FunctionalInterface
    private interface CursorCheck {
        void check(RecordCursor cursor, RecordMetadata metadata);
    }

    private static double[] arrayAddScalar(double[] a, double scalar) {
        if (a == null) {
            return null;
        }
        final double[] out = new double[a.length];
        for (int i = 0; i < a.length; i++) {
            out[i] = a[i] + scalar;
        }
        return out;
    }

    private static double arrayAvg(double[] a) {
        if (a == null) {
            return Double.NaN;
        }
        double sum = 0.0;
        int count = 0;
        for (double v : a) {
            if (Numbers.isFinite(v)) {
                sum += v;
                count++;
            }
        }
        return count == 0 ? Double.NaN : sum / count;
    }

    private static double[] arrayBinary(double[] a, double[] b, char op) {
        if (a == null || b == null) {
            return null;
        }
        final double[] out = new double[a.length];
        for (int i = 0; i < a.length; i++) {
            out[i] = switch (op) {
                case '+' -> a[i] + b[i];
                case '-' -> a[i] - b[i];
                case '*' -> a[i] * b[i];
                case '/' -> a[i] / b[i];
                default -> throw new IllegalArgumentException(String.valueOf(op));
            };
        }
        return out;
    }

    private static int arrayCount(double[] a) {
        if (a == null) {
            return 0;
        }
        int count = 0;
        for (double v : a) {
            if (Numbers.isFinite(v)) {
                count++;
            }
        }
        return count;
    }

    private static double[] arrayCumSum(double[] a) {
        if (a == null) {
            return null;
        }
        double sum = Double.NaN;
        double comp = 0.0;
        final double[] out = new double[a.length];
        for (int i = 0; i < a.length; i++) {
            final double v = a[i];
            if (Numbers.isFinite(v)) {
                if (comp == 0.0 && Numbers.isNull(sum)) {
                    sum = 0.0;
                }
                final double y = v - comp;
                final double t = sum + y;
                comp = t - sum - y;
                sum = t;
            }
            out[i] = sum;
        }
        return comp == 0.0 && Numbers.isNull(sum) ? null : out;
    }

    private static boolean arrayEquals(double[] a, double[] b) {
        if (a == null && b == null) {
            return true;
        }
        if (a == null || b == null || a.length != b.length) {
            return false;
        }
        for (int i = 0; i < a.length; i++) {
            if (!Numbers.equals(a[i], b[i])) {
                return false;
            }
        }
        return true;
    }

    private static double arrayMax(double[] a) {
        if (a == null) {
            return Double.NaN;
        }
        double max = Double.NEGATIVE_INFINITY;
        boolean has = false;
        for (double v : a) {
            if (Numbers.isFinite(v)) {
                if (!has || v > max) {
                    max = v;
                    has = true;
                }
            }
        }
        return has ? max : Double.NaN;
    }

    private static double arrayMin(double[] a) {
        if (a == null) {
            return Double.NaN;
        }
        double min = Double.POSITIVE_INFINITY;
        boolean has = false;
        for (double v : a) {
            if (Numbers.isFinite(v)) {
                if (!has || v < min) {
                    min = v;
                    has = true;
                }
            }
        }
        return has ? min : Double.NaN;
    }

    private static double[] arrayNeg(double[] a) {
        if (a == null) {
            return null;
        }
        final double[] out = new double[a.length];
        for (int i = 0; i < a.length; i++) {
            out[i] = -a[i];
        }
        return out;
    }

    private static double[] arrayRound(double[] a, int scale) {
        if (a == null) {
            return null;
        }
        final double[] out = new double[a.length];
        for (int i = 0; i < a.length; i++) {
            out[i] = Numbers.isFinite(a[i]) ? Numbers.roundHalfUpPosScale(a[i], scale) : Double.NaN;
        }
        return out;
    }

    private static double[] arraySortDesc(double[] a, boolean nullsFirst) {
        if (a == null) {
            return null;
        }
        final double[] finite = new double[a.length];
        int finiteCount = 0;
        for (double v : a) {
            if (Numbers.isFinite(v)) {
                finite[finiteCount++] = v;
            }
        }
        Arrays.sort(finite, 0, finiteCount);
        final int nanCount = a.length - finiteCount;
        final double[] out = new double[a.length];
        int pos = 0;
        if (nullsFirst) {
            for (int i = 0; i < nanCount; i++) {
                out[pos++] = Double.NaN;
            }
        }
        for (int i = finiteCount - 1; i >= 0; i--) {
            out[pos++] = finite[i];
        }
        if (!nullsFirst) {
            for (int i = 0; i < nanCount; i++) {
                out[pos++] = Double.NaN;
            }
        }
        return out;
    }

    private static double arraySubscript(double[] a, int pgIndex) {
        if (a == null) {
            return Double.NaN;
        }
        final int idx = pgIndex < 0 ? a.length + pgIndex : pgIndex - 1;
        return idx < 0 || idx >= a.length ? Double.NaN : a[idx];
    }

    private static double arraySumKahan(double[] a) {
        if (a == null) {
            return Double.NaN;
        }
        double sum = Double.NaN;
        double comp = 0.0;
        for (double v : a) {
            if (Numbers.isFinite(v)) {
                if (comp == 0.0 && Numbers.isNull(sum)) {
                    sum = 0.0;
                }
                final double y = v - comp;
                final double t = sum + y;
                comp = t - sum - y;
                sum = t;
            }
        }
        return sum;
    }

    private static void assertBatchCursor(String sql, CursorCheck check) throws SqlException {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                check.check(cursor, factory.getMetadata());
            }
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private static void assertDoubleArrayEq(double[] expected, ArrayView actual, double delta) {
        if (expected == null) {
            Assert.assertTrue("expected null array", actual.isNull());
            return;
        }
        Assert.assertFalse("expected non-null array", actual.isNull());
        Assert.assertEquals(expected.length, actual.getDimLen(0));
        for (int i = 0; i < expected.length; i++) {
            assertDoubleEq(expected[i], actual.getDouble(i), delta);
        }
    }

    private static void assertDoubleEq(double expected, double actual, double delta) {
        if (Double.isNaN(expected)) {
            Assert.assertTrue("expected NaN, got " + actual, Double.isNaN(actual));
        } else {
            Assert.assertEquals(expected, actual, delta);
        }
    }

    private static boolean contains(String text, String needle) {
        return text != null && text.contains(needle);
    }

    private static boolean containsTwo(String text, String first, String second) {
        if (text == null) {
            return false;
        }
        final int pos = text.indexOf(first);
        return pos >= 0 && text.indexOf(second, pos + first.length()) >= 0;
    }

    private static double dotProduct(double[] a, double[] b) {
        if (a == null || b == null) {
            return 0.0;
        }
        double sum = 0.0;
        for (int i = 0; i < a.length; i++) {
            if (Numbers.isFinite(a[i]) && Numbers.isFinite(b[i])) {
                sum += a[i] * b[i];
            }
        }
        return sum;
    }

    private static double[] flatten2d(double[][] m) {
        if (m == null) {
            return null;
        }
        int total = 0;
        for (double[] row : m) {
            total += row.length;
        }
        final double[] out = new double[total];
        int pos = 0;
        for (double[] row : m) {
            System.arraycopy(row, 0, out, pos, row.length);
            pos += row.length;
        }
        return out;
    }

    private static long floorDayWithTz(long ts, TimeZoneRules tzRules, long origin) {
        return Micros.floorDD(CommonUtils.floorUtcToLocal(tzRules, ts, 'd'), 1, origin);
    }

    private static long floorHourWithTz(long ts, TimeZoneRules tzRules, long origin) {
        final long local = ts + tzRules.getOffset(ts);
        final long result = Micros.floorHH(local, 1, origin);
        final long gap = result != Numbers.LONG_NULL ? tzRules.getDstGapOffset(result) : 0;
        return gap != 0 ? Micros.floorHH(result - gap, 1, origin) : result;
    }

    private static String leftStr(String s, int count) {
        if (s == null) {
            return null;
        }
        final int len = s.length();
        final int take = count >= 0 ? Math.min(len, count) : Math.max(0, len + count);
        return s.substring(0, take);
    }

    private static String leftVarchar(String s, int count) {
        if (s == null) {
            return null;
        }
        final int cpLen = s.codePointCount(0, s.length());
        final int take = count >= 0 ? Math.min(cpLen, count) : Math.max(0, cpLen + count);
        return s.substring(0, s.offsetByCodePoints(0, take));
    }

    private static String nullif(String a, String b) {
        return a == null || a.equals(b) ? null : a;
    }

    private static String readText(Record rec, RecordMetadata metadata, int col) {
        if (ColumnType.isVarchar(metadata.getColumnType(col))) {
            final Utf8Sequence u = rec.getVarcharA(col);
            return u == null ? null : u.toString();
        }
        final CharSequence cs = rec.getStrA(col);
        return cs == null ? null : cs.toString();
    }

    private static boolean regexFind(String text, Pattern pattern) {
        return text != null && pattern.matcher(text).find();
    }

    private static String rightStr(String s, int count) {
        if (s == null) {
            return null;
        }
        final int len = s.length();
        final int take = count >= 0 ? Math.min(len, count) : Math.max(0, len + count);
        return s.substring(len - take);
    }

    private static String rightVarchar(String s, int count) {
        if (s == null) {
            return null;
        }
        final int cpLen = s.codePointCount(0, s.length());
        final int take = count >= 0 ? Math.min(cpLen, count) : Math.max(0, cpLen + count);
        return s.substring(s.offsetByCodePoints(0, cpLen - take));
    }

    private static double[] scalarSubArray(double scalar, double[] a) {
        if (a == null) {
            return null;
        }
        final double[] out = new double[a.length];
        for (int i = 0; i < a.length; i++) {
            out[i] = scalar - a[i];
        }
        return out;
    }

    private static double[] sliceCol2(double[][] m) {
        if (m == null) {
            return null;
        }
        if (m.length == 0 || m[0].length < 2) {
            return new double[0];
        }
        final double[] out = new double[m.length];
        for (int i = 0; i < m.length; i++) {
            out[i] = m[i][1];
        }
        return out;
    }

    private static String substringFromUtf16(String s, int rawStart) {
        if (s == null) {
            return null;
        }
        final int start = Math.max(0, rawStart - 1);
        return start < s.length() ? s.substring(start) : "";
    }

    private static String substringUtf16(String s, int rawStart, int len) {
        // QuestDB folds constant length == 0 in substring(col, start, 0) to "" even when col is NULL.
        if (len == 0) {
            return "";
        }
        if (s == null) {
            return null;
        }
        final int start = Math.max(0, rawStart - 1);
        final int end = Math.min(s.length(), rawStart + len - 1);
        return len > 0 && start < end ? s.substring(start, end) : "";
    }

    private static String trimSpaces(String s, boolean left, boolean right) {
        if (s == null) {
            return null;
        }
        int lo = 0;
        int hi = s.length();
        if (left) {
            while (lo < hi && s.charAt(lo) == ' ') {
                lo++;
            }
        }
        if (right) {
            while (hi > lo && s.charAt(hi - 1) == ' ') {
                hi--;
            }
        }
        return s.substring(lo, hi);
    }

    private static TimeZoneRules zoneRules(String tz, TimestampDriver driver) throws NumericException {
        return DateLocaleFactory.EN_LOCALE.getZoneRules(
                Numbers.decodeLowInt(DateLocaleFactory.EN_LOCALE.matchZone(tz, 0, tz.length())),
                driver.getTZRuleResolution()
        );
    }
}
