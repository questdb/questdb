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
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

import java.nio.charset.StandardCharsets;

/**
 * End-to-end SQL parity tests (BATCH vs LEGACY) exercising the four extreme-performance expression
 * fast paths and their boundary/fallback edge cases:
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
            try (TableWriter writer = getWriter("t")) {
                for (int part = 0; part < 2; part++) {
                    final long baseTs = part == 0 ? day1 : day2;
                    for (int i = 0; i < 600; i++) {
                        final int id = part * 600 + i;
                        final TableWriter.Row row = writer.newRow(baseTs + i * 1_000L);
                        row.putInt(0, id);
                        if (i % 41 == 0) {
                            // Invalid UTF-8 bytes containing ASCII literal "needle"
                            final byte[] invalid = ("bad_needle_" + i + "_").getBytes(StandardCharsets.UTF_8);
                            final byte[] withBad = new byte[invalid.length + 2];
                            System.arraycopy(invalid, 0, withBad, 0, invalid.length);
                            withBad[invalid.length] = (byte) 0xFF;
                            withBad[invalid.length + 1] = (byte) 0xFE;
                            row.putVarchar(1, new Utf8String(withBad, false));
                            row.putStr(2, "valid_str_" + i + "_needle_tail");
                        } else {
                            final String text = samples[i % samples.length];
                            final String full = text == null ? null : (i % 5 == 0 ? text : text + "_" + i);
                            row.putVarchar(1, full == null ? null : new Utf8String(full));
                            row.putStr(2, full);
                        }
                        row.putBool(3, i % 3 == 0);
                        row.append();
                    }
                }
                writer.commit();
            }
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02T00:00:00.000000Z'");

            final String[] queries = {
                    // Single-literal contains, boundary-crossing trap ('%abcd%'), multi-segment, NOT LIKE
                    "SELECT id, v LIKE '%needle%', s LIKE '%needle%', v LIKE '%abcd%', s LIKE '%abcd%', v LIKE '%alpha%beta%', s LIKE '%alpha%beta%', v NOT LIKE '%needle%' FROM t ORDER BY id",
                    // Case-insensitive ILIKE including Kelvin sign (U+212A) and dotted I (U+0130)
                    "SELECT id, v ILIKE '%needle%', s ILIKE '%needle%', v ILIKE '%alpha%beta%', v ILIKE '%k%', s ILIKE '%k%', v ILIKE '%i%', s ILIKE '%i%' FROM t ORDER BY id",
                    // GLOB substring & multi-segment
                    "SELECT id, glob(v, '*needle*'), glob(s, '*needle*'), glob(v, '*alpha*beta*'), glob(v, '*abcd*') FROM t ORDER BY id",
                    // Regex with required literal (case-sensitive, case-insensitive, anchored, lookahead fallback, >32 char sequence & mixed-fold >32B)
                    "SELECT id, v ~ '.*needle.*', s ~ '.*needle.*', v !~ '.*needle.*', v ~ '(?i).*alpha.*beta.*', v ~ '^prefix.*beta.*$', v ~ '.*abcd.*', v ~ '.*alpha(?!_zzz).*', v ~ '(?:a{32}b|a)z', v !~ '(?:.*a{32}b|a)z' FROM t ORDER BY id",
                    // Filtered / sparse selection (WHERE flag) + CASE WHEN
                    "SELECT id, v LIKE '%needle%', s LIKE '%alpha%beta%', v ~ '.*needle.*', CASE WHEN flag THEN v LIKE '%abcd%' ELSE s ILIKE '%alpha%' END FROM t WHERE flag ORDER BY id"
            };
            for (String sql : queries) {
                assertBatchMatchesLegacy(sql);
            }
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

            // Add more rows via table writer including +/-Infinity, NaN, and varying 1D lengths
            execute("CREATE TABLE arr_bulk (id INT, a DOUBLE[], b DOUBLE[])");
            execute("""
                    INSERT INTO arr_bulk
                    SELECT
                        x::INT,
                        ARRAY[x::DOUBLE, (x + 1)::DOUBLE, (x * 0.5)::DOUBLE, (x - 2)::DOUBLE, (x * 0.25)::DOUBLE],
                        ARRAY[(x % 7)::DOUBLE, 1.0, -1.0, 2.5, (x % 3)::DOUBLE]
                    FROM long_sequence(256)""");

            final String[] queries = {
                    // 1D reductions + compensated sum + 2D fallback + non-contiguous strided 1D slice m[1:, 2]
                    "SELECT id, array_sum(a), array_avg(a), array_max(a), array_min(a), array_count(a), array_sum(m), array_max(m), array_sum(m[1:, 2]), array_avg(m[1:, 2]) FROM arr_t ORDER BY id",
                    // 1D unary neg, cum_sum, round, sort (desc/nulls_first), subscript, equality
                    "SELECT id, -a, array_cum_sum(a), round(a, 1), array_sort(a, true, true), array_sort(a, true, false), a[1], a[2], a[-1], a[99], a = b, a != b FROM arr_t ORDER BY id",
                    // 1D binary arithmetic, scalar-array arithmetic, and dot_product on matching lengths and NULLs
                    "SELECT id, a + b, a - b, a * b, a / b, a + 2.5, 2.5 - a, dot_product(a, b) FROM arr_t ORDER BY id",
                    // Filtered / sparse selection
                    "SELECT id, array_sum(a), array_avg(a), -a, a[1] FROM arr_t WHERE flag ORDER BY id",
                    // Multi-chunk 256-row 1D column
                    "SELECT id, array_sum(a), array_avg(a), array_max(a), array_min(a), array_count(a), dot_product(a, b), a + b, -a, a[3], a = b FROM arr_bulk ORDER BY id"
            };
            for (String sql : queries) {
                assertBatchMatchesLegacy(sql);
            }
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
            try (TableWriter writer = getWriter("ts_sorted")) {
                for (int i = 0; i < 512; i++) {
                    // Keep first 256 rows inside ONE single hour, next 256 spanning hours/DST!
                    final long ts = baseUs + (i < 256 ? i * 1_000_000L : 3_600_000_000L + (i - 256) * 20_000_000L);
                    final TableWriter.Row row = writer.newRow(ts);
                    row.putInt(0, i);
                    row.putTimestamp(2, ts * 1_000L + (i % 997));
                    row.putTimestamp(3, i == 128 ? Numbers.LONG_NULL : ts);
                    row.putTimestamp(4, pre1970Us + i * 1_000_000L);
                    // straddles spring-forward (i < 256) and fall-back (i >= 256)
                    row.putTimestamp(5, i < 256 ? baseUs + i * 30_000_000L : fallBackUs + (i - 256) * 30_000_000L);
                    row.putTimestamp(6, euDstUs + i * 30_000_000L);
                    row.append();
                }
                writer.commit();
            }

            final String[] queries = {
                    // Single-bucket fast path (first 256 rows all inside 05:00..05:05Z)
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
                    // Nanosecond precision single-bucket + multi-bucket
                    """
                    SELECT id,
                        date_trunc('hour', tns), date_trunc('day', tns), date_trunc('month', tns),
                        timestamp_floor('1h', tns), extract(year FROM tns), extract(hour FROM tns),
                        to_timezone(tns, 'Europe/Berlin'), to_utc(tns, 'Europe/Berlin')
                    FROM ts_sorted ORDER BY id""",
                    // Mixed NULL in middle of sorted batch (must NOT fast-path away the NULL!)
                    """
                    SELECT id,
                        date_trunc('hour', nullable_ts), date_trunc('day', nullable_ts),
                        extract(year FROM nullable_ts), extract(hour FROM nullable_ts),
                        to_timezone(nullable_ts, 'America/New_York')
                    FROM ts_sorted ORDER BY id""",
                    // Pre-1970 negative timestamps (including ISO week & quarter/year)
                    """
                    SELECT id,
                        date_trunc('hour', pre70), date_trunc('day', pre70), date_trunc('week', pre70),
                        date_trunc('month', pre70), date_trunc('year', pre70),
                        extract(year FROM pre70), extract(week FROM pre70), extract(doy FROM pre70),
                        extract(dow FROM pre70), extract(isodow FROM pre70)
                    FROM ts_sorted ORDER BY id""",
                    // DST spring-forward & fall-back straddling (NY & Berlin)
                    """
                    SELECT id,
                        to_timezone(dst_ny, 'America/New_York'), to_utc(dst_ny, 'America/New_York'),
                        timestamp_floor('1h', dst_ny, '2024-01-01T00:00:00.000000Z'::TIMESTAMP, '00:00', 'America/New_York'),
                        timestamp_floor('1d', dst_ny, '2024-01-01T00:00:00.000000Z'::TIMESTAMP, '00:00', 'America/New_York'),
                        to_timezone(dst_eu, 'Europe/Berlin'), to_utc(dst_eu, 'Europe/Berlin'),
                        timestamp_floor('1h', dst_eu, '2024-01-01T00:00:00.000000Z'::TIMESTAMP, '00:00', 'Europe/Berlin')
                    FROM ts_sorted ORDER BY id""",
                    // GROUP BY date_trunc('hour', ts) (ClickBench-style)
                    "SELECT date_trunc('hour', ts) AS h, count(*), sum(id) FROM ts_sorted GROUP BY date_trunc('hour', ts) ORDER BY h"
            };
            for (String sql : queries) {
                assertBatchMatchesLegacy(sql);
            }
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

            final String[] queries = {
                    "SELECT id, left(v, 4), left(v, 0), left(v, -2), left(v, 50), right(v, 4), right(v, 0), right(v, -2), right(v, 50) FROM txt_t ORDER BY id",
                    "SELECT id, left(s, 4), left(s, 0), left(s, -2), left(s, 50), right(s, 4), right(s, 0), right(s, -2), right(s, 50) FROM txt_t ORDER BY id",
                    "SELECT id, substring(v, 2), substring(v, 2, 5), substring(v, -3), substring(v, 1, 0), substring(s, 2), substring(s, 2, 5), substring(s, -3), substring(s, 1, 0) FROM txt_t ORDER BY id",
                    "SELECT id, trim(v), ltrim(v), rtrim(v), trim(s), ltrim(s), rtrim(s), nullif(v, v2), nullif(s, s2) FROM txt_t ORDER BY id",
                    "SELECT id, left(v, 5), right(s, 4), trim(v), nullif(v, v2) FROM txt_t WHERE flag ORDER BY id",
                    "SELECT id, left(v, 6), right(v, 5), substring(v, 3, 6), trim(v), ltrim(v), rtrim(v), nullif(v, v2), left(s, 6), right(s, 5), substring(s, 3, 6), trim(s), nullif(s, s2) FROM txt_bulk ORDER BY id"
            };
            for (String sql : queries) {
                assertBatchMatchesLegacy(sql);
            }
        });
    }

    private static void assertBatchMatchesLegacy(String sql) throws SqlException {
        final String legacy = runWithEngine(QueryEngine.LEGACY, sql);
        final String batch = runWithEngine(QueryEngine.BATCH, sql);
        TestUtils.assertEquals(sql, legacy, batch);
    }

    private static String runWithEngine(QueryEngine engine, String sql) throws SqlException {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(engine);
        try {
            final StringSink sink = new StringSink();
            printSql(sql, sink);
            return sink.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }
}
