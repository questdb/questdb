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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Decimals;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.millitime.DateFormatUtils;
import io.questdb.std.datetime.nanotime.NanosFormatUtils;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.HashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Exhaustive tests for generic Parquet metadata-direct single-group aggregations
 * ({@code COUNT(*)}, {@code COUNT(col)}, {@code MIN(col)}, {@code MAX(col)}) on both
 * {@code read_parquet()} and {@code FORMAT PARQUET} tables across {@code mmap}, {@code io},
 * and {@code direct_io} read modes.
 */
public class ParquetMetadataAggregateTest extends AbstractCairoTest {
    private static final String[] ALL_MODES = {"mmap", "io", "direct_io"};

    @Override
    @Before
    public void setUp() {
        super.setUp();
        inputRoot = root;
    }

    @Override
    @After
    public void tearDown() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        sqlExecutionContext.setQueryEngine(configuration.getSqlQueryEngine());
        super.tearDown();
    }

    @Test
    public void testAlterTableAddColumnAlterTypeTruncateAndFactoryReuse() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE alter_pq (
                        ts TIMESTAMP,
                        i INT,
                        l LONG,
                        d DOUBLE,
                        v VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO alter_pq
                    SELECT
                        '2024-01-01T00:00:00'::TIMESTAMP + (x - 1) * 1_000_000L,
                        CASE WHEN x % 5 = 0 THEN NULL ELSE x::INT - 500 END,
                        CASE WHEN x % 7 = 0 THEN NULL ELSE x * 100L END,
                        CASE WHEN x % 3 = 0 THEN NULL ELSE x * 0.5 END,
                        CASE WHEN x % 4 = 0 THEN NULL ELSE 's_' || x END
                    FROM long_sequence(2_000)
                    """);
            execute("INSERT INTO alter_pq VALUES ('2024-01-02T00:00:00', 1, 1, 1.0, 'a')");
            execute("ALTER TABLE alter_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            execute("ALTER TABLE alter_pq DROP PARTITION LIST '2024-01-02'");

            // Add nullable and non-nullable columns after partition 1 is already Parquet.
            execute("ALTER TABLE alter_pq ADD COLUMN added_i INT");
            execute("ALTER TABLE alter_pq ADD COLUMN added_s SHORT");
            execute("ALTER TABLE alter_pq ADD COLUMN added_b BOOLEAN");
            execute("ALTER TABLE alter_pq ADD COLUMN added_v VARCHAR");
            execute("""
                    INSERT INTO alter_pq
                    SELECT
                        '2024-01-03T00:00:00'::TIMESTAMP + (x - 1) * 1_000_000L,
                        x::INT + 10_000,
                        x * 200L,
                        x * 1.25,
                        'p2_' || x,
                        CASE WHEN x % 2 = 0 THEN NULL ELSE (x + 50)::INT END,
                        (x % 100 + 1)::SHORT,
                        true,
                        CASE WHEN x % 3 = 0 THEN NULL ELSE 'av_' || x END
                    FROM long_sequence(1_500)
                    """);
            execute("INSERT INTO alter_pq VALUES ('2024-01-04T00:00:00', 1, 1, 1.0, 'a', 1, 1, true, 'z')");
            execute("ALTER TABLE alter_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-04'");
            execute("ALTER TABLE alter_pq DROP PARTITION LIST '2024-01-04'");

            // Nullable added columns must skip absent partitions (contribute 0 to count, ignored by min/max).
            assertAllModesReturns(
                    "SELECT min(added_i), max(added_i), count(added_i), count(added_v), count(*) FROM alter_pq",
                    "min\tmax\tcount\tcount1\tcount2\n51\t1549\t750\t1000\t3500\n"
            );
            // Non-nullable added columns (SHORT/BOOLEAN) decode to 0/false in older partitions -> must fall back accurately!
            assertAllModesReturns(
                    "SELECT min(added_s), max(added_s), count(added_s), min(added_b), max(added_b) FROM alter_pq",
                    "min\tmax\tcount\tmin1\tmax1\n0\t100\t3500\t0.0\t1.0\n"
            );
            // Combined existing + added columns.
            assertAllModesReturns(
                    "SELECT min(i), max(i), count(i), min(added_i), max(added_i), count(added_i), count(*) FROM alter_pq",
                    "min\tmax\tcount\tmin1\tmax1\tcount1\tcount2\n-499\t11500\t3100\t51\t1549\t750\t3500\n"
            );

            // ALTER COLUMN TYPE: older Parquet partitions have INT, newer schema has LONG -> must fall back accurately!
            execute("ALTER TABLE alter_pq ALTER COLUMN i TYPE LONG");
            assertAllModesReturns(
                    "SELECT min(i), max(i), count(i), count(*) FROM alter_pq",
                    "min\tmax\tcount\tcount1\n-499\t11500\t3100\t3500\n"
            );

            // Factory reuse across INSERT, TRUNCATE, and re-INSERT across all read modes.
            final String reuseSql = "SELECT min(l), max(l), count(l), min(d), max(d), count(d), count(*) FROM alter_pq";
            final String reuseHeader = "min\tmax\tcount\tmin1\tmax1\tcount1\tcount2\n";
            final String expectedInitial = reuseHeader + "100\t300000\t3215\t0.5\t1875.0\t2834\t3500\n";
            final String expectedEmpty = reuseHeader + "null\tnull\t0\tnull\tnull\t0\t0\n";
            final String expectedReinserted = reuseHeader + "-5000\t-10\t500\t2.5\t1250.0\t500\t500\n";
            for (int m = 0; m < ALL_MODES.length; m++) {
                final String mode = ALL_MODES[m];
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(reuseSql)) {
                    assertFactoryReturns(factory, m == 0 ? expectedInitial : expectedReinserted);

                    execute("TRUNCATE TABLE alter_pq");
                    assertFactoryReturns(factory, expectedEmpty);

                    execute("""
                            INSERT INTO alter_pq (ts, i, l, d, v)
                            SELECT
                                '2024-02-01T00:00:00'::TIMESTAMP + (x - 1) * 1_000_000L,
                                x,
                                -x * 10L,
                                x * 2.5,
                                'r_' || x
                            FROM long_sequence(500)
                            """);
                    execute("INSERT INTO alter_pq (ts, i, l, d, v) VALUES ('2024-02-02T00:00:00', 1, 1, 1.0, 'a')");
                    execute("ALTER TABLE alter_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-02-02'");
                    execute("ALTER TABLE alter_pq DROP PARTITION LIST '2024-02-02'");
                    assertFactoryReturns(factory, expectedReinserted);
                }
            }
        });
    }

    @Test
    public void testEmptyAllNullPartialNullAndSingleRowShapes() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Empty FORMAT PARQUET table (0 rows)
            execute("""
                    CREATE TABLE empty_pq (
                        ts TIMESTAMP,
                        b BOOLEAN,
                        by BYTE,
                        sh SHORT,
                        ch CHAR,
                        i INT,
                        ip IPV4,
                        l LONG,
                        dt DATE,
                        tns TIMESTAMP_NS,
                        f FLOAT,
                        d DOUBLE,
                        dec8 DECIMAL(2, 1),
                        dec64 DECIMAL(15, 2),
                        v VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            final String allAggs = """
                    SELECT
                        count(*),
                        min(b), max(b),
                        count(by), min(by), max(by),
                        count(sh), min(sh), max(sh),
                        count(ch), min(ch), max(ch),
                        count(i), min(i), max(i),
                        count(ip), min(ip), max(ip),
                        count(l), min(l), max(l),
                        count(dt), min(dt), max(dt),
                        count(tns), min(tns), max(tns),
                        count(f), min(f), max(f),
                        count(d), min(d), max(d),
                        count(dec8), min(dec8), max(dec8),
                        count(dec64), min(dec64), max(dec64),
                        count(v)
                    FROM %s
                    """;
            final String allAggsHeader = autoHeader(
                    "count",
                    "min", "max",
                    "count", "min", "max",
                    "count", "min", "max",
                    "count", "min", "max",
                    "count", "min", "max",
                    "count", "min", "max",
                    "count", "min", "max",
                    "count", "min", "max",
                    "count", "min", "max",
                    "count", "min", "max",
                    "count", "min", "max",
                    "count", "min", "max",
                    "count", "min", "max",
                    "count"
            );
            final String expectedEmpty = allAggsHeader
                    + "0\tnull\tnull\t0\tnull\tnull\t0\tnull\tnull\t0\t\t\t0\tnull\tnull\t0\t\t\t0\tnull\tnull"
                    + "\t0\t\t\t0\t\t\t0\tnull\tnull\t0\tnull\tnull\t0\t\t\t0\t\t\t0\n";
            assertAllModesReturns(String.format(allAggs, "empty_pq"), expectedEmpty);

            // 2. Single-row Parquet file and table
            execute("""
                    INSERT INTO empty_pq VALUES (
                        '2024-05-01T00:00:00'::TIMESTAMP,
                        true, 7::BYTE, -12::SHORT, 'Z', 42, '10.0.0.1'::IPV4, 1234567890123L,
                        '2024-05-01'::DATE, '2024-05-01T00:00:00.123456789Z'::TIMESTAMP_NS,
                        1.5f, -2.25d, 9.5m, 123456.78m, 'hello'
                    )
                    """);
            final String expectedSingleRow = allAggsHeader
                    + "1\t1.0\t1.0\t1\t7\t7\t1\t-12\t-12\t1\tZ\tZ\t1\t42\t42\t1\t10.0.0.1\t10.0.0.1"
                    + "\t1\t1234567890123\t1234567890123\t1\t2024-05-01T00:00:00.000Z\t2024-05-01T00:00:00.000Z"
                    + "\t1\t2024-05-01T00:00:00.123456789Z\t2024-05-01T00:00:00.123456789Z"
                    + "\t1\t1.5\t1.5\t1\t-2.25\t-2.25\t1\t9.5\t9.5\t1\t123456.78\t123456.78\t1\n";
            final String singleFile = "single_row_meta_agg.parquet";
            exportTableToParquet("empty_pq", singleFile, 100, 1024, ParquetCompression.COMPRESSION_UNCOMPRESSED, true);
            assertAllModesReturns(String.format(allAggs, "read_parquet('" + singleFile + "')"), expectedSingleRow);

            execute("INSERT INTO empty_pq (ts) VALUES ('2024-05-02T00:00:00')");
            execute("ALTER TABLE empty_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-05-02'");
            execute("ALTER TABLE empty_pq DROP PARTITION LIST '2024-05-02'");
            assertAllModesReturns(String.format(allAggs, "empty_pq"), expectedSingleRow);

            // 3. Multi-RG file with RG0 all-NULL, RG1 non-NULL, RG2 partial-NULL, RG3 all-NULL
            execute("""
                    CREATE TABLE null_shapes AS (
                        SELECT
                            '2024-06-01T00:00:00'::TIMESTAMP + (x - 1) * 1_000_000L ts,
                            CASE
                                WHEN x <= 500 OR x > 1500 THEN NULL
                                WHEN x > 1000 AND x % 2 = 0 THEN NULL
                                ELSE (x - 800)::INT
                            END i_mixed,
                            NULL::INT i_all_null,
                            CASE
                                WHEN x <= 500 OR x > 1500 THEN NULL
                                ELSE (x * 1000L)
                            END l_mixed,
                            NULL::LONG l_all_null,
                            CASE
                                WHEN x <= 500 OR x > 1500 THEN NULL
                                ELSE (x * 0.25)
                            END d_mixed,
                            NULL::DOUBLE d_all_null,
                            NULL::VARCHAR v_all_null,
                            CASE WHEN x <= 500 THEN NULL ELSE 'v_' || x END v_mixed
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            final String nullFile = "null_shapes_meta_agg.parquet";
            exportTableToParquet("null_shapes", nullFile, 500, 1024, ParquetCompression.COMPRESSION_ZSTD, true);
            assertAllModesReturns(
                    "SELECT count(*), count(i_mixed), min(i_mixed), max(i_mixed), count(i_all_null), min(i_all_null), max(i_all_null), "
                            + "count(l_mixed), min(l_mixed), max(l_mixed), count(l_all_null), min(l_all_null), max(l_all_null), "
                            + "count(d_mixed), min(d_mixed), max(d_mixed), count(d_all_null), min(d_all_null), max(d_all_null), "
                            + "count(v_all_null), count(v_mixed) FROM read_parquet('" + nullFile + "')",
                    autoHeader(
                            "count", "count", "min", "max", "count", "min", "max",
                            "count", "min", "max", "count", "min", "max",
                            "count", "min", "max", "count", "min", "max",
                            "count", "count"
                    )
                            + "2000\t750\t-299\t699\t0\tnull\tnull\t1000\t501000\t1500000\t0\tnull\tnull"
                            + "\t1000\t125.25\t375.0\t0\tnull\tnull\t0\t1500\n"
            );

            // Convert null_shapes to FORMAT PARQUET too
            execute("INSERT INTO null_shapes (ts) VALUES ('2024-06-02T00:00:00')");
            execute("ALTER TABLE null_shapes CONVERT PARTITION TO PARQUET WHERE ts < '2024-06-02'");
            execute("ALTER TABLE null_shapes DROP PARTITION LIST '2024-06-02'");
            assertAllModesReturns(
                    "SELECT count(*), count(i_mixed), min(i_mixed), max(i_mixed), count(i_all_null), min(i_all_null), max(i_all_null), "
                            + "count(l_mixed), min(l_mixed), max(l_mixed), count(d_mixed), min(d_mixed), max(d_mixed), "
                            + "count(v_all_null), count(v_mixed) FROM null_shapes",
                    autoHeader(
                            "count", "count", "min", "max", "count", "min", "max",
                            "count", "min", "max", "count", "min", "max",
                            "count", "count"
                    )
                            + "2000\t750\t-299\t699\t0\tnull\tnull\t1000\t501000\t1500000\t1000\t125.25\t375.0\t0\t1500\n"
            );
        });
    }

    @Test
    public void testExternalSentinelsNanInfDecimalAndNoStatsFallbackParity() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Existing external Parquet test fixtures with sentinels, decimals, and NaNs.
            copyResourceToRoot("/parquet/attached_int_sentinels.parquet", "attached_int_sentinels.parquet");
            copyResourceToRoot("/parquet/decimal_flba_physical.parquet", "decimal_flba_physical.parquet");
            copyResourceToRoot("/parquet/decimal_int_physical.parquet", "decimal_int_physical.parquet");
            copyResourceToRoot("/parquet/questdb_8_3_5_nan.parquet", "questdb_8_3_5_nan.parquet");

            // attached_int_sentinels.parquet has INT_MIN/LONG_MIN sentinel values -> must fall back cleanly!
            assertAllModesReturns(
                    "SELECT count(*), count(i), min(i), max(i), count(l), min(l), max(l) FROM read_parquet('attached_int_sentinels.parquet')",
                    "count\tcount1\tmin\tmax\tcount2\tmin1\tmax1\n2\t1\t1\t1\t1\t1\t1\n"
            );
            // Decimal physical encodings (FLBA + INT32/INT64) — 8..64-bit metadata-direct + 128/256-bit fallback
            final String expectedDecimal6 = autoHeader(
                    "count", "count", "min", "max", "count", "min", "max",
                    "count", "min", "max", "count", "min", "max",
                    "count", "min", "max", "count", "min", "max"
            )
                    + "20\t19\t-9.0\t9.9\t19\t-9.0\t9.9\t19\t-9.0\t9.9\t19\t-9.0\t9.9\t19\t-9.0\t9.9\t19\t-9.0\t9.9\n";
            assertAllModesReturns(
                    "SELECT count(*), count(d2), min(d2), max(d2), count(d4), min(d4), max(d4), "
                            + "count(d5), min(d5), max(d5), count(d9), min(d9), max(d9), "
                            + "count(d11), min(d11), max(d11), count(d18), min(d18), max(d18) "
                            + "FROM read_parquet('decimal_flba_physical.parquet')",
                    expectedDecimal6
            );
            assertAllModesReturns(
                    "SELECT count(*), count(d2), min(d2), max(d2), count(d4), min(d4), max(d4), "
                            + "count(d5), min(d5), max(d5), count(d9), min(d9), max(d9), "
                            + "count(d11), min(d11), max(d11), count(d18), min(d18), max(d18) "
                            + "FROM read_parquet('decimal_int_physical.parquet')",
                    expectedDecimal6
            );
            assertAllModesReturns(
                    "SELECT count(*), count(d25), min(d25), max(d25), count(d40), min(d40), max(d40) "
                            + "FROM read_parquet('decimal_flba_physical.parquet')",
                    "count\tcount1\tmin\tmax\tcount2\tmin1\tmax1\n20\t19\t-9.0\t9.9\t19\t-9.0\t9.9\n"
            );
            // QuestDB 8.3.5 NaN file
            assertAllModesReturns(
                    "SELECT count(*), count(d), min(d), max(d), count(f), min(f), max(f) FROM read_parquet('questdb_8_3_5_nan.parquet')",
                    "count\tcount1\tmin\tmax\tcount2\tmin1\tmax1\n6\t5\t1.0\t6.0\t5\t1.0\t6.0\n"
            );

            // 2. +/-Infinity, NaN, -0.0, and (char) 0 in QuestDB-written Parquet -> must fall back cleanly!
            execute("""
                    CREATE TABLE special_vals (
                        ts TIMESTAMP,
                        f_inf FLOAT,
                        d_inf DOUBLE,
                        d_neg_zero DOUBLE,
                        ch_zero CHAR,
                        i INT
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO special_vals VALUES
                        ('2024-07-01T00:00:01', 1.5f, 2.5d, -0.0d, 'A', 10),
                        ('2024-07-01T00:00:02', 1.0f / 0.0f, 1.0d / 0.0d, 0.0d, 0::CHAR, 20),
                        ('2024-07-01T00:00:03', -1.0f / 0.0f, -1.0d / 0.0f, 5.0d, 'Z', -5),
                        ('2024-07-01T00:00:04', NULL, NULL, NULL, NULL, NULL)
                    """);
            final String specialFile = "special_vals_meta_agg.parquet";
            exportTableToParquet("special_vals", specialFile, 2, 1024, ParquetCompression.COMPRESSION_UNCOMPRESSED, true);
            assertAllModesReturns(
                    "SELECT count(*), count(f_inf), min(f_inf), max(f_inf), count(d_inf), min(d_inf), max(d_inf), "
                            + "count(d_neg_zero), min(d_neg_zero), max(d_neg_zero), count(ch_zero), min(ch_zero), max(ch_zero), "
                            + "count(i), min(i), max(i) FROM read_parquet('" + specialFile + "')",
                    autoHeader(
                            "count", "count", "min", "max", "count", "min", "max",
                            "count", "min", "max", "count", "min", "max",
                            "count", "min", "max"
                    )
                            + "4\t1\t1.5\t1.5\t1\t2.5\t2.5\t3\t-0.0\t5.0\t2\tA\tZ\t3\t-5\t20\n"
            );

            // Also test as FORMAT PARQUET table
            execute("INSERT INTO special_vals (ts) VALUES ('2024-07-02T00:00:00')");
            execute("ALTER TABLE special_vals CONVERT PARTITION TO PARQUET WHERE ts < '2024-07-02'");
            execute("ALTER TABLE special_vals DROP PARTITION LIST '2024-07-02'");
            assertAllModesReturns(
                    "SELECT count(*), count(f_inf), min(f_inf), max(f_inf), count(d_inf), min(d_inf), max(d_inf), "
                            + "count(d_neg_zero), min(d_neg_zero), max(d_neg_zero), count(ch_zero), min(ch_zero), max(ch_zero) "
                            + "FROM special_vals",
                    autoHeader(
                            "count", "count", "min", "max", "count", "min", "max",
                            "count", "min", "max", "count", "min", "max"
                    )
                            + "4\t1\t1.5\t1.5\t1\t2.5\t2.5\t3\t-0.0\t5.0\t2\tA\tZ\n"
            );

            // 3. Parquet file written WITHOUT statistics -> must fall back cleanly!
            final String noStatsFile = "no_stats_meta_agg.parquet";
            execute("""
                    CREATE TABLE no_stats_src AS (
                        SELECT
                            '2024-08-01T00:00:00'::TIMESTAMP + x * 1_000_000L ts,
                            (x - 100)::INT i,
                            x * 10L l,
                            x * 0.5 d
                        FROM long_sequence(1_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            exportTableToParquet("no_stats_src", noStatsFile, 250, 1024, ParquetCompression.COMPRESSION_UNCOMPRESSED, false);
            assertAllModesReturns(
                    "SELECT count(*), count(i), min(i), max(i), count(l), min(l), max(l), count(d), min(d), max(d) "
                            + "FROM read_parquet('" + noStatsFile + "')",
                    autoHeader("count", "count", "min", "max", "count", "min", "max", "count", "min", "max")
                            + "1000\t1000\t-99\t900\t1000\t10\t10000\t1000\t0.5\t500.0\n"
            );
        });
    }

    @Test
    public void testFaultInjectionOomAndCircuitBreakerZeroLeaks() throws Exception {
        final AtomicBoolean failNextPmOpen = new AtomicBoolean();
        final AtomicBoolean failNextPmRead = new AtomicBoolean();
        final ConcurrentHashMap<Long, Boolean> openPmFds = new ConcurrentHashMap<>();
        final TestFilesFacadeImpl faultFf = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                openPmFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.endsWithAscii(name, "_pm") && failNextPmOpen.compareAndSet(true, false)) {
                    return -1;
                }
                final long fd = super.openRO(name);
                if (fd >= 0 && Utf8s.endsWithAscii(name, "_pm")) {
                    openPmFds.put(fd, Boolean.TRUE);
                }
                return fd;
            }

            @Override
            public long openRODirect(LPSZ name) {
                if (Utf8s.endsWithAscii(name, "_pm") && failNextPmOpen.compareAndSet(true, false)) {
                    return -1;
                }
                final long fd = super.openRODirect(name);
                if (fd >= 0 && Utf8s.endsWithAscii(name, "_pm")) {
                    openPmFds.put(fd, Boolean.TRUE);
                }
                return fd;
            }

            @Override
            public long openRONoCache(LPSZ name) {
                if (Utf8s.endsWithAscii(name, "_pm") && failNextPmOpen.compareAndSet(true, false)) {
                    return -1;
                }
                final long fd = super.openRONoCache(name);
                if (fd >= 0 && Utf8s.endsWithAscii(name, "_pm")) {
                    openPmFds.put(fd, Boolean.TRUE);
                }
                return fd;
            }

            @Override
            public long read(long fd, long buf, long len, long offset) {
                if (openPmFds.containsKey(fd) && failNextPmRead.compareAndSet(true, false)) {
                    return -1;
                }
                return super.read(fd, buf, len, offset);
            }
        };

        final TestWorkerPool pool = new TestWorkerPool(2, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(faultFf, () -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.execute("""
                        CREATE TABLE fault_pq AS (
                            SELECT
                                '2024-04-01T00:00:00'::TIMESTAMP + ((x - 1) / 1_000) * 86_400_000_000L + ((x - 1) % 1_000) * 1_000L ts,
                                x::INT i,
                                x * 10L l
                            FROM long_sequence(3_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                engine.execute("INSERT INTO fault_pq VALUES ('2024-04-05T00:00:00', 1, 1)", context);
                engine.execute("ALTER TABLE fault_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-04-05'", context);
                engine.execute("ALTER TABLE fault_pq DROP PARTITION LIST '2024-04-05'", context);

                final String sql = "SELECT min(i), max(i), count(i), min(l), max(l), count(*) FROM fault_pq";
                final String expected = "min\tmax\tcount\tmin1\tmax1\tcount1\n1\t3000\t3000\t10\t30000\t3000\n";

                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
                context.setQueryEngine(QueryEngine.BATCH);

                // 1. Tripped circuit breaker fails cleanly without leaking
                final AtomicBoolean cancelTripped = new AtomicBoolean(true);
                final AtomicBooleanCircuitBreaker cb = new AtomicBooleanCircuitBreaker(engine) {
                    @Override
                    public boolean checkIfTripped() {
                        return cancelTripped.get() || super.checkIfTripped();
                    }

                    @Override
                    public int getState() {
                        return cancelTripped.get() ? STATE_CANCELLED : super.getState();
                    }

                    @Override
                    public void statefulThrowExceptionIfTrippedNoThrottle() {
                        if (cancelTripped.get()) {
                            throw CairoException.queryCancelled(-1);
                        }
                        super.statefulThrowExceptionIfTrippedNoThrottle();
                    }
                };
                try (SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 2)) {
                    cancelCtx.with(context.getSecurityContext(), null, null, -1, cb);
                    cancelCtx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, cancelCtx).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(cancelCtx)) {
                        while (cursor.hasNext()) {
                            // drain
                        }
                        Assert.fail("expected cancellation exception");
                    } catch (CairoException expectedErr) {
                        Assert.assertTrue(expectedErr.isInterruption());
                    }
                    assertZeroTrackedMemory(cancelCtx);
                }

                // 2. Inject _pm open failure and read failure -> must fail cleanly with 0 leaked FDs
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    failNextPmOpen.set(true);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            // drain
                        }
                        Assert.fail("expected _pm open failure");
                    } catch (CairoException expectedErr) {
                        // expected
                    }
                    Assert.assertTrue("leaked _pm FDs after open failure", openPmFds.isEmpty());
                    assertZeroTrackedMemory(context);

                    failNextPmRead.set(true);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            // drain
                        }
                        Assert.fail("expected _pm read failure");
                    } catch (CairoException expectedErr) {
                        // expected
                    }
                    Assert.assertTrue("leaked _pm FDs after read failure", openPmFds.isEmpty());
                    assertZeroTrackedMemory(context);

                    // 3. Subsequent clean execution on the SAME factory succeeds!
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                    }
                    Assert.assertTrue("leaked _pm FDs after clean execution", openPmFds.isEmpty());
                    assertZeroTrackedMemory(context);
                }
            } finally {
                failNextPmOpen.set(false);
                failNextPmRead.set(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testFormatParquetTableAllTypesZeroDataReadsAndMixedFallback() throws Exception {
        final AtomicBoolean counting = new AtomicBoolean();
        final AtomicInteger dataParquetOpens = new AtomicInteger();
        final AtomicInteger pmOpens = new AtomicInteger();
        final AtomicInteger anyMmaps = new AtomicInteger();
        final TestFilesFacadeImpl trackingFf = new TestFilesFacadeImpl() {
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (counting.get()) {
                    anyMmaps.incrementAndGet();
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRO(LPSZ name) {
                recordOpen(name);
                return super.openRO(name);
            }

            @Override
            public long openRODirect(LPSZ name) {
                recordOpen(name);
                return super.openRODirect(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                recordOpen(name);
                return super.openRONoCache(name);
            }

            private void recordOpen(LPSZ name) {
                if (!counting.get()) {
                    return;
                }
                if (Utf8s.endsWithAscii(name, "data.parquet")) {
                    dataParquetOpens.incrementAndGet();
                } else if (Utf8s.endsWithAscii(name, "_pm")) {
                    pmOpens.incrementAndGet();
                }
            }
        };

        final TestWorkerPool pool = new TestWorkerPool(2, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(trackingFf, () -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.execute("""
                        CREATE TABLE fmt_pq (
                            ts TIMESTAMP,
                            b BOOLEAN,
                            by BYTE,
                            sh SHORT,
                            ch CHAR,
                            i INT,
                            ip IPV4,
                            l LONG,
                            dt DATE,
                            tns TIMESTAMP_NS,
                            f FLOAT,
                            d DOUBLE,
                            dec16 DECIMAL(4, 2),
                            dec64 DECIMAL(15, 2),
                            v VARCHAR,
                            s SYMBOL
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                engine.execute("""
                        INSERT INTO fmt_pq
                        SELECT
                            '2024-03-01T00:00:00'::TIMESTAMP + ((x - 1) / 2_000) * 86_400_000_000L + ((x - 1) % 2_000) * 1_000L,
                            (x % 2 = 0),
                            ((x % 200) - 100)::BYTE,
                            ((x % 10_000) - 5_000)::SHORT,
                            (65 + (x % 26))::CHAR,
                            CASE WHEN x % 11 = 0 THEN NULL ELSE (x * 7 - 50_000)::INT END,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE (x::INT + 1)::IPV4 END,
                            CASE WHEN x % 17 = 0 THEN NULL ELSE (x * 1_000_000L - 5_000_000_000L) END,
                            CASE WHEN x % 19 = 0 THEN NULL ELSE ('2020-01-01'::DATE + (x % 1_000) * 86_400_000L) END,
                            CASE WHEN x % 23 = 0 THEN NULL ELSE ('2024-01-01T00:00:00.000000000Z'::TIMESTAMP_NS + x * 1_000_000_000L) END,
                            CASE WHEN x % 29 = 0 THEN NULL ELSE ((x % 500) - 250.5)::FLOAT END,
                            CASE WHEN x % 31 = 0 THEN NULL ELSE ((x % 1_000) - 500.25)::DOUBLE END,
                            CASE WHEN x % 37 = 0 THEN NULL ELSE (((x % 180) - 90) * 0.5)::DECIMAL(4, 2) END,
                            CASE WHEN x % 41 = 0 THEN NULL ELSE (((x - 4_000) * 100 + (x % 100)) * 0.01)::DECIMAL(15, 2) END,
                            CASE WHEN x % 5 = 0 THEN NULL ELSE 'val_' || x END,
                            CASE WHEN x % 6 = 0 THEN NULL ELSE 'sym_' || (x % 50) END
                        FROM long_sequence(8_000)
                        """, context);

                final String sql = """
                        SELECT
                            count(*),
                            min(b), max(b),
                            count(by), min(by), max(by),
                            count(sh), min(sh), max(sh),
                            count(ch), min(ch), max(ch),
                            count(i), min(i), max(i),
                            count(ip), min(ip), max(ip),
                            count(l), min(l), max(l),
                            count(dt), min(dt), max(dt),
                            count(tns), min(tns), max(tns),
                            count(f), min(f), max(f),
                            count(d), min(d), max(d),
                            count(dec16), min(dec16), max(dec16),
                            count(dec64), min(dec64), max(dec64),
                            count(v), count(s)
                        FROM fmt_pq
                        """;

                final String expected = expectedFmtPqAgg();

                // 1. All-NATIVE table -> falls back cleanly across all modes
                for (String mode : ALL_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    assertBatchReturns(compiler, context, sql, expected);
                }

                // 2. Mixed NATIVE + PARQUET (2 Parquet, 2 Native) -> falls back cleanly across all modes
                engine.execute("ALTER TABLE fmt_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-03-03'", context);
                for (String mode : ALL_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    assertBatchReturns(compiler, context, sql, expected);
                }

                // 3. All-PARQUET (4 partitions) -> metadata-direct path reads ONLY _pm, ZERO data.parquet opens!
                engine.execute("INSERT INTO fmt_pq (ts) VALUES ('2024-03-10T00:00:00')", context);
                engine.execute("ALTER TABLE fmt_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-03-10'", context);
                engine.execute("ALTER TABLE fmt_pq DROP PARTITION LIST '2024-03-10'", context);
                // Refresh pooled TableReader after DDL so reader reload mmaps are not counted in the query pass.
                try (TableReader ignored = engine.getReader("fmt_pq")) {
                    Assert.assertNotNull(ignored);
                }

                for (String mode : new String[]{"io", "direct_io"}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    dataParquetOpens.set(0);
                    pmOpens.set(0);
                    anyMmaps.set(0);
                    assertBatchReturnsCounting(compiler, context, sql, expected, counting);
                    Assert.assertEquals("mode=" + mode + " must open 0 data.parquet files on metadata-direct hit", 0, dataParquetOpens.get());
                    Assert.assertEquals("mode=" + mode + " must open 4 _pm files (1 per partition)", 4, pmOpens.get());
                    Assert.assertEquals("mode=" + mode + " must perform 0 mmaps", 0, anyMmaps.get());
                }

                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                assertBatchReturns(compiler, context, sql, expected);
            } finally {
                counting.set(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testReadParquetAllTypesAndZeroDataChunkReads() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE rp_src (
                        ts TIMESTAMP,
                        b BOOLEAN,
                        by BYTE,
                        sh SHORT,
                        ch CHAR,
                        i INT,
                        ip IPV4,
                        l LONG,
                        dt DATE,
                        tns TIMESTAMP_NS,
                        f FLOAT,
                        d DOUBLE,
                        dec16 DECIMAL(4, 2),
                        dec64 DECIMAL(15, 2),
                        v VARCHAR,
                        s SYMBOL,
                        pad VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO rp_src
                    SELECT
                        '2024-01-01T00:00:00'::TIMESTAMP + x * 1_000_000L,
                        (x % 3 = 0),
                        ((x % 200) - 100)::BYTE,
                        ((x % 20_000) - 10_000)::SHORT,
                        (65 + (x % 26))::CHAR,
                        CASE WHEN x % 7 = 0 THEN NULL ELSE (x * 13 - 20_000)::INT END,
                        CASE WHEN x % 9 = 0 THEN NULL ELSE (x::INT + 10)::IPV4 END,
                        CASE WHEN x % 11 = 0 THEN NULL ELSE (x * 99_999L - 10_000_000L) END,
                        CASE WHEN x % 13 = 0 THEN NULL ELSE ('2022-01-01'::DATE + (x % 365) * 86_400_000L) END,
                        CASE WHEN x % 17 = 0 THEN NULL ELSE ('2024-01-01T00:00:00.000000000Z'::TIMESTAMP_NS + x * 5_000_000L) END,
                        CASE WHEN x % 19 = 0 THEN NULL ELSE ((x % 1_000) - 500.5)::FLOAT END,
                        CASE WHEN x % 23 = 0 THEN NULL ELSE ((x % 2_000) - 1000.25)::DOUBLE END,
                        CASE WHEN x % 29 = 0 THEN NULL ELSE (((x % 180) - 90) * 0.5)::DECIMAL(4, 2) END,
                        CASE WHEN x % 31 = 0 THEN NULL ELSE (((x - 5_000) * 100 + (x % 100)) * 0.01)::DECIMAL(15, 2) END,
                        CASE WHEN x % 5 = 0 THEN NULL ELSE 'str_' || x END,
                        CASE WHEN x % 6 = 0 THEN NULL ELSE 'sym_' || (x % 20) END,
                        'padding_payload_text_to_make_data_chunks_much_larger_than_footer_' || x
                    FROM long_sequence(12_000)
                    """);
            final String file = "rp_all_types_meta_agg.parquet";
            exportTableToParquet("rp_src", file, 1_500, 4_096, ParquetCompression.COMPRESSION_UNCOMPRESSED, true);

            final String metaSql = "SELECT count(*), min(b), max(b), count(by), min(by), max(by), "
                    + "count(sh), min(sh), max(sh), count(ch), min(ch), max(ch), "
                    + "count(i), min(i), max(i), count(ip), min(ip), max(ip), "
                    + "count(l), min(l), max(l), count(dt), min(dt), max(dt), "
                    + "count(tns), min(tns), max(tns), count(f), min(f), max(f), "
                    + "count(d), min(d), max(d), count(dec16), min(dec16), max(dec16), "
                    + "count(dec64), min(dec64), max(dec64), count(v), count(s), count(pad) "
                    + "FROM read_parquet('" + file + "')";
            final String expectedMeta = expectedRpMetaAgg();
            final String expectedFullScan = expectedRpFullScanAgg();
            assertAllModesReturns(metaSql, expectedMeta);

            // Verify zero column-chunk data reads in io and direct_io: READ_BYTES of metadata-direct query
            // must be dramatically smaller than a full-scan aggregate over the same columns (e.g. sum(l), sum(length(pad))).
            final String fullScanSql = "SELECT sum(i), sum(l), sum(length(pad)) FROM read_parquet('" + file + "')";
            for (String mode : new String[]{"io", "direct_io"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                final PlanAnalysis metaEv = runAndVerifyWithMetrics(metaSql, expectedMeta);
                final PlanAnalysis fullEv = runAndVerifyWithMetrics(fullScanSql, expectedFullScan);
                final long metaBytes = metaEv.getMetric(PlanAnalysis.Metric.READ_BYTES);
                final long fullBytes = fullEv.getMetric(PlanAnalysis.Metric.READ_BYTES);
                Assert.assertTrue(
                        "metadata-direct read_parquet() in " + mode + " must read far fewer bytes than full scan "
                                + "[metaBytes=" + metaBytes + ", fullBytes=" + fullBytes + ']',
                        metaBytes < fullBytes / 10
                );
            }
        });
    }

    @Test
    public void testSqlContextsAndNonBypassGuards() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE ctx_src AS (
                        SELECT
                            '2024-09-01T00:00:00'::TIMESTAMP + x * 1_000_000L ts,
                            (x % 10)::INT grp,
                            CASE WHEN x % 8 = 0 THEN NULL ELSE (x * 3 - 500)::INT END a,
                            CASE WHEN x % 9 = 0 THEN NULL ELSE (x * 7L - 1_000L) END b,
                            CASE WHEN x % 4 = 0 THEN NULL ELSE 'v_' || (x % 50) END c
                        FROM long_sequence(4_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            final String file = "ctx_guards_meta_agg.parquet";
            exportTableToParquet("ctx_src", file, 500, 1024, ParquetCompression.COMPRESSION_ZSTD, true);

            // Convert ctx_src to FORMAT PARQUET as well so we verify both read_parquet() and FORMAT PARQUET.
            execute("INSERT INTO ctx_src VALUES ('2024-09-02T00:00:00', 0, 1, 1, 'x')");
            execute("ALTER TABLE ctx_src CONVERT PARTITION TO PARQUET WHERE ts < '2024-09-02'");
            execute("ALTER TABLE ctx_src DROP PARTITION LIST '2024-09-02'");

            final String[] ctxExpected = expectedCtxGuardResults();
            final String[] sources = {"read_parquet('" + file + "')", "ctx_src"};
            for (String src : sources) {
                // 1. Subquery & CTE with column reordering / renaming projection (tests column remapping!)
                assertAllModesReturns(
                        "SELECT min(y), max(x), count(z), count(*) FROM (SELECT b AS x, a AS y, c AS z FROM " + src + ")",
                        ctxExpected[0]
                );
                assertAllModesReturns(
                        "WITH cte AS (SELECT c AS c1, a AS a1, b AS b1 FROM " + src + ") "
                                + "SELECT count(c1), min(b1), max(a1), count(*) FROM cte",
                        ctxExpected[1]
                );
                // 2. HAVING above single-group aggregate (both matching and filtering out the 1 row)
                assertAllModesReturns("SELECT min(a), max(b), count(*) FROM " + src + " HAVING count(*) > 100", ctxExpected[2]);
                assertAllModesReturns("SELECT min(a), max(b), count(*) FROM " + src + " HAVING count(*) > 100_000", "min\tmax\tcount\n");
                // 3. WHERE filter (MUST NOT bypass filter!)
                assertAllModesReturns("SELECT min(a), max(a), count(a), count(*) FROM " + src + " WHERE grp = 3", ctxExpected[3]);
                assertAllModesReturns("SELECT min(b), max(b), count(b), count(*) FROM " + src + " WHERE a > 500", ctxExpected[4]);
                // 4. GROUP BY (MUST NOT bypass!)
                assertAllModesReturns("SELECT grp, min(a), max(b), count(c), count(*) FROM " + src + " GROUP BY grp ORDER BY grp", ctxExpected[5]);
                // 5. Aggregate FILTER (WHERE ...) (MUST NOT bypass!)
                assertAllModesReturns("SELECT min(a) FILTER (WHERE grp < 5), max(b) FILTER (WHERE grp >= 5), count(*) FROM " + src, ctxExpected[6]);
                // 6. Expressions and casts inside aggregates (MUST fall back accurately!)
                assertAllModesReturns("SELECT min(a + 1), max(b * 2), min(a::DOUBLE), max(b::DOUBLE) FROM " + src, ctxExpected[7]);
                // 7. UNION ALL / EXCEPT / INTERSECT
                assertAllModesReturns(
                        "SELECT min(a) m, count(b) c FROM " + src
                                + " UNION ALL SELECT max(a) m, count(c) c FROM " + src,
                        ctxExpected[8]
                );
                // 8. EXPLAIN does not throw
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
                final StringSink plan = new StringSink();
                printSql("EXPLAIN SELECT min(a), max(b), count(c), count(*) FROM " + src, plan);
                Assert.assertTrue("expected non-empty EXPLAIN plan", plan.length() > 0);
            }

            // 9. Bind variable in HAVING and WHERE
            bindVariableService.clear();
            bindVariableService.setLong(0, 100L);
            assertAllModesReturns("SELECT min(a), max(b), count(*) FROM read_parquet('" + file + "') HAVING count(*) > $1", ctxExpected[2]);
            bindVariableService.clear();
            bindVariableService.setInt(0, 3);
            assertAllModesReturns("SELECT min(a), max(b), count(*) FROM read_parquet('" + file + "') WHERE grp = $1", ctxExpected[9]);
        });
    }

    @Test
    public void testSignedZeroBitExactFloatAndDoubleExtrema() throws Exception {
        assertMemoryLeak(() -> {
            // QuestDB's Parquet writer canonicalizes max(-0.0) -> +0.0 and min(+0.0) -> -0.0 per
            // parquet.thrift; metadata stats MUST bail on zero extrema so IEEE-754 sign bits match
            // row-level execution on both read_parquet() and FORMAT PARQUET tables.
            execute("""
                    CREATE TABLE signed_zero_pq (
                        ts TIMESTAMP,
                        f_neg FLOAT,
                        f_pos FLOAT,
                        d_neg DOUBLE,
                        d_pos DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO signed_zero_pq VALUES
                        ('2024-09-01T00:00:01', -5.0f, 0.0f, -5.0d, 0.0d),
                        ('2024-09-01T00:00:02', (-1.0f * 0.0f)::FLOAT, 5.0f, -1.0d * 0.0d, 5.0d)
                    """);
            final String file = "signed_zero_extrema.parquet";
            exportTableToParquet("signed_zero_pq", file, 2, 1024, ParquetCompression.COMPRESSION_UNCOMPRESSED, true);

            execute("INSERT INTO signed_zero_pq VALUES ('2024-09-02T00:00:00', 1.0f, 1.0f, 1.0d, 1.0d)");
            execute("ALTER TABLE signed_zero_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-09-02'");
            execute("ALTER TABLE signed_zero_pq DROP PARTITION LIST '2024-09-02'");

            final int expectedMaxFNegBits = Float.floatToRawIntBits(-0.0f);
            final int expectedMinFPosBits = Float.floatToRawIntBits(0.0f);
            final long expectedMaxDNegBits = Double.doubleToRawLongBits(-0.0d);
            final long expectedMinDPosBits = Double.doubleToRawLongBits(0.0d);
            final String[] sources = {"read_parquet('" + file + "')", "signed_zero_pq"};
            for (String src : sources) {
                final String extremaSql = "SELECT max(f_neg), min(f_pos), max(d_neg), min(d_pos) FROM " + src;
                final String countSql = "SELECT count(f_neg), count(f_pos), count(d_neg), count(d_pos), count(*) FROM " + src;
                assertAllModesReturns(countSql, "count\tcount1\tcount2\tcount3\tcount4\n2\t2\t2\t2\t2\n");

                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (String mode : ALL_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    try (RecordCursorFactory factory = select(extremaSql);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int pass = 0; pass < 2; pass++) {
                            if (pass > 0) {
                                cursor.toTop();
                            }
                            Assert.assertTrue(cursor.hasNext());
                            final Record r = cursor.getRecord();
                            Assert.assertEquals(
                                    "max(f_neg) sign bit mismatch in " + mode + " on " + src,
                                    expectedMaxFNegBits,
                                    Float.floatToRawIntBits(r.getFloat(0))
                            );
                            Assert.assertEquals(
                                    "min(f_pos) sign bit mismatch in " + mode + " on " + src,
                                    expectedMinFPosBits,
                                    Float.floatToRawIntBits(r.getFloat(1))
                            );
                            Assert.assertEquals(
                                    "max(d_neg) sign bit mismatch in " + mode + " on " + src,
                                    expectedMaxDNegBits,
                                    Double.doubleToRawLongBits(r.getDouble(2))
                            );
                            Assert.assertEquals(
                                    "min(d_pos) sign bit mismatch in " + mode + " on " + src,
                                    expectedMinDPosBits,
                                    Double.doubleToRawLongBits(r.getDouble(3))
                            );
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                    assertZeroTrackedMemory(sqlExecutionContext);
                }
            }
        });
    }

    private void assertAllModesReturns(String sql, String expected) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            for (String mode : ALL_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                try (RecordCursorFactory factory = select(sql);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                    cursor.toTop();
                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                }
                assertZeroTrackedMemory(sqlExecutionContext);
            }
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private void assertFactoryReturns(RecordCursorFactory factory, String expected) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                cursor.toTop();
                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            }
            assertZeroTrackedMemory(sqlExecutionContext);
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private static PlanAnalysis assertBatchReturns(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws Exception {
        return assertBatchReturnsCounting(compiler, context, sql, expected, null);
    }

    private static PlanAnalysis assertBatchReturnsCounting(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected,
            AtomicBoolean counting
    ) throws Exception {
        context.setQueryEngine(QueryEngine.BATCH);
        if (counting != null) {
            counting.set(true);
        }
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            return metrics.metrics();
        } finally {
            if (counting != null) {
                counting.set(false);
            }
            assertZeroTrackedMemory(context);
        }
    }

    private static String autoHeader(String... baseNames) {
        final HashMap<String, Integer> counts = new HashMap<>();
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < baseNames.length; i++) {
            if (i > 0) {
                sb.append('\t');
            }
            final String name = baseNames[i];
            final int seen = counts.getOrDefault(name, 0);
            sb.append(name);
            if (seen > 0) {
                sb.append(seen);
            }
            counts.put(name, seen + 1);
        }
        sb.append('\n');
        return sb.toString();
    }

    private static String[] expectedCtxGuardResults() {
        long countAll = 0;
        long countA = 0, countB = 0, countC = 0;
        int minA = Integer.MAX_VALUE, maxA = Integer.MIN_VALUE;
        long minB = Long.MAX_VALUE, maxB = Long.MIN_VALUE;
        long g3Count = 0, g3CountA = 0;
        int g3MinA = Integer.MAX_VALUE, g3MaxA = Integer.MIN_VALUE;
        long g3MaxB = Long.MIN_VALUE;
        long aGt500Count = 0, aGt500CountB = 0;
        long aGt500MinB = Long.MAX_VALUE, aGt500MaxB = Long.MIN_VALUE;
        final int[] grpMinA = new int[10];
        final long[] grpMaxB = new long[10];
        final long[] grpCountC = new long[10];
        final long[] grpCount = new long[10];
        for (int g = 0; g < 10; g++) {
            grpMinA[g] = Integer.MAX_VALUE;
            grpMaxB[g] = Long.MIN_VALUE;
        }
        int filterMinA = Integer.MAX_VALUE;
        long filterMaxB = Long.MIN_VALUE;

        for (int x = 1; x <= 4_000; x++) {
            countAll++;
            final int grp = x % 10;
            final boolean aNonNull = x % 8 != 0;
            final int a = x * 3 - 500;
            final boolean bNonNull = x % 9 != 0;
            final long b = x * 7L - 1_000L;
            final boolean cNonNull = x % 4 != 0;

            grpCount[grp]++;
            if (aNonNull) {
                countA++;
                if (a < minA) {
                    minA = a;
                }
                if (a > maxA) {
                    maxA = a;
                }
                if (a < grpMinA[grp]) {
                    grpMinA[grp] = a;
                }
                if (grp < 5 && a < filterMinA) {
                    filterMinA = a;
                }
                if (a > 500) {
                    aGt500Count++;
                    if (bNonNull) {
                        aGt500CountB++;
                        if (b < aGt500MinB) {
                            aGt500MinB = b;
                        }
                        if (b > aGt500MaxB) {
                            aGt500MaxB = b;
                        }
                    }
                }
            }
            if (bNonNull) {
                countB++;
                if (b < minB) {
                    minB = b;
                }
                if (b > maxB) {
                    maxB = b;
                }
                if (b > grpMaxB[grp]) {
                    grpMaxB[grp] = b;
                }
                if (grp >= 5 && b > filterMaxB) {
                    filterMaxB = b;
                }
            }
            if (cNonNull) {
                countC++;
                grpCountC[grp]++;
            }
            if (grp == 3) {
                g3Count++;
                if (aNonNull) {
                    g3CountA++;
                    if (a < g3MinA) {
                        g3MinA = a;
                    }
                    if (a > g3MaxA) {
                        g3MaxA = a;
                    }
                }
                if (bNonNull && b > g3MaxB) {
                    g3MaxB = b;
                }
            }
        }

        final String[] res = new String[10];
        // 0: SELECT min(y), max(x), count(z), count(*) FROM (SELECT b AS x, a AS y, c AS z FROM src)
        res[0] = "min\tmax\tcount\tcount1\n" + minA + '\t' + maxB + '\t' + countC + '\t' + countAll + '\n';
        // 1: WITH cte ... SELECT count(c1), min(b1), max(a1), count(*) FROM cte
        res[1] = "count\tmin\tmax\tcount1\n" + countC + '\t' + minB + '\t' + maxA + '\t' + countAll + '\n';
        // 2: SELECT min(a), max(b), count(*) FROM src HAVING count(*) > 100
        res[2] = "min\tmax\tcount\n" + minA + '\t' + maxB + '\t' + countAll + '\n';
        // 3: SELECT min(a), max(a), count(a), count(*) FROM src WHERE grp = 3
        res[3] = "min\tmax\tcount\tcount1\n" + g3MinA + '\t' + g3MaxA + '\t' + g3CountA + '\t' + g3Count + '\n';
        // 4: SELECT min(b), max(b), count(b), count(*) FROM src WHERE a > 500
        res[4] = "min\tmax\tcount\tcount1\n" + aGt500MinB + '\t' + aGt500MaxB + '\t' + aGt500CountB + '\t' + aGt500Count + '\n';
        // 5: SELECT grp, min(a), max(b), count(c), count(*) FROM src GROUP BY grp ORDER BY grp
        final StringBuilder gsb = new StringBuilder("grp\tmin\tmax\tcount\tcount1\n");
        for (int g = 0; g < 10; g++) {
            gsb.append(g).append('\t').append(grpMinA[g]).append('\t').append(grpMaxB[g])
                    .append('\t').append(grpCountC[g]).append('\t').append(grpCount[g]).append('\n');
        }
        res[5] = gsb.toString();
        // 6: SELECT min(a) FILTER (WHERE grp < 5), max(b) FILTER (WHERE grp >= 5), count(*) FROM src
        res[6] = "min\tmax\tcount\n" + filterMinA + '\t' + filterMaxB + '\t' + countAll + '\n';
        // 7: SELECT min(a + 1), max(b * 2), min(a::DOUBLE), max(b::DOUBLE) FROM src
        final StringSink castSink = new StringSink();
        castSink.put("min\tmax\tmin1\tmax1\n").put(minA + 1).put('\t').put(maxB * 2L).put('\t');
        Numbers.append(castSink, (double) minA);
        castSink.put('\t');
        Numbers.append(castSink, (double) maxB);
        castSink.put('\n');
        res[7] = castSink.toString();
        // 8: SELECT min(a) m, count(b) c FROM src UNION ALL SELECT max(a) m, count(c) c FROM src
        res[8] = "m\tc\n" + minA + '\t' + countB + '\n' + maxA + '\t' + countC + '\n';
        // 9: SELECT min(a), max(b), count(*) FROM ... WHERE grp = 3
        res[9] = "min\tmax\tcount\n" + g3MinA + '\t' + g3MaxB + '\t' + g3Count + '\n';
        return res;
    }

    private static String expectedFmtPqAgg() throws Exception {
        final long dateBase = DateFormatUtils.parseUTCDate("2020-01-01T00:00:00.000Z");
        final long tnsBase = NanosFormatUtils.parseNSecUTC("2024-01-01T00:00:00.000000000Z");
        int minBy = Integer.MAX_VALUE, maxBy = Integer.MIN_VALUE;
        int minSh = Integer.MAX_VALUE, maxSh = Integer.MIN_VALUE;
        char minCh = Character.MAX_VALUE, maxCh = 0;
        long cntI = 0, cntIp = 0, cntL = 0, cntDt = 0, cntTns = 0, cntF = 0, cntD = 0, cntDec16 = 0, cntDec64 = 0, cntV = 0, cntS = 0;
        int minI = Integer.MAX_VALUE, maxI = Integer.MIN_VALUE;
        long minIp = Long.MAX_VALUE, maxIp = Long.MIN_VALUE;
        long minL = Long.MAX_VALUE, maxL = Long.MIN_VALUE;
        long minDt = Long.MAX_VALUE, maxDt = Long.MIN_VALUE;
        long minTns = Long.MAX_VALUE, maxTns = Long.MIN_VALUE;
        float minF = Float.POSITIVE_INFINITY, maxF = Float.NEGATIVE_INFINITY;
        double minD = Double.POSITIVE_INFINITY, maxD = Double.NEGATIVE_INFINITY;
        long minDec16 = Long.MAX_VALUE, maxDec16 = Long.MIN_VALUE;
        long minDec64 = Long.MAX_VALUE, maxDec64 = Long.MIN_VALUE;

        for (long x = 1; x <= 8_000; x++) {
            final byte by = (byte) ((x % 200) - 100);
            if (by < minBy) {
                minBy = by;
            }
            if (by > maxBy) {
                maxBy = by;
            }
            final short sh = (short) ((x % 10_000) - 5_000);
            if (sh < minSh) {
                minSh = sh;
            }
            if (sh > maxSh) {
                maxSh = sh;
            }
            final char ch = (char) (65 + (x % 26));
            if (ch < minCh) {
                minCh = ch;
            }
            if (ch > maxCh) {
                maxCh = ch;
            }
            if (x % 11 != 0) {
                cntI++;
                final int v = (int) (x * 7 - 50_000);
                if (v < minI) {
                    minI = v;
                }
                if (v > maxI) {
                    maxI = v;
                }
            }
            if (x % 13 != 0) {
                cntIp++;
                final long ip = (x + 1) & 0xFFFF_FFFFL;
                if (ip < minIp) {
                    minIp = ip;
                }
                if (ip > maxIp) {
                    maxIp = ip;
                }
            }
            if (x % 17 != 0) {
                cntL++;
                final long v = x * 1_000_000L - 5_000_000_000L;
                if (v < minL) {
                    minL = v;
                }
                if (v > maxL) {
                    maxL = v;
                }
            }
            if (x % 19 != 0) {
                cntDt++;
                // DATE + n * 86_400_000L adds microseconds before casting back to DATE millis (+86_400 ms per unit).
                final long v = dateBase + (x % 1_000) * 86_400L;
                if (v < minDt) {
                    minDt = v;
                }
                if (v > maxDt) {
                    maxDt = v;
                }
            }
            if (x % 23 != 0) {
                cntTns++;
                final long v = tnsBase + x * 1_000_000_000L;
                if (v < minTns) {
                    minTns = v;
                }
                if (v > maxTns) {
                    maxTns = v;
                }
            }
            if (x % 29 != 0) {
                cntF++;
                final float v = (float) ((x % 500) - 250.5);
                if (v < minF) {
                    minF = v;
                }
                if (v > maxF) {
                    maxF = v;
                }
            }
            if (x % 31 != 0) {
                cntD++;
                final double v = (x % 1_000) - 500.25;
                if (v < minD) {
                    minD = v;
                }
                if (v > maxD) {
                    maxD = v;
                }
            }
            if (x % 37 != 0) {
                cntDec16++;
                final long v = ((x % 180) - 90) * 50; // * 0.5 at scale 2
                if (v < minDec16) {
                    minDec16 = v;
                }
                if (v > maxDec16) {
                    maxDec16 = v;
                }
            }
            if (x % 41 != 0) {
                cntDec64++;
                final long v = (x - 4_000) * 100 + (x % 100); // * 0.01 at scale 2
                if (v < minDec64) {
                    minDec64 = v;
                }
                if (v > maxDec64) {
                    maxDec64 = v;
                }
            }
            if (x % 5 != 0) {
                cntV++;
            }
            if (x % 6 != 0) {
                cntS++;
            }
        }

        final StringSink sink = new StringSink();
        sink.put(autoHeader(
                "count", "min", "max",
                "count", "min", "max", "count", "min", "max", "count", "min", "max",
                "count", "min", "max", "count", "min", "max", "count", "min", "max",
                "count", "min", "max", "count", "min", "max", "count", "min", "max",
                "count", "min", "max", "count", "min", "max", "count", "min", "max",
                "count", "count"
        ));
        sink.put(8_000).put("\t0.0\t1.0");
        sink.put('\t').put(8_000).put('\t').put(minBy).put('\t').put(maxBy);
        sink.put('\t').put(8_000).put('\t').put(minSh).put('\t').put(maxSh);
        sink.put('\t').put(8_000).put('\t').put(minCh).put('\t').put(maxCh);
        sink.put('\t').put(cntI).put('\t').put(minI).put('\t').put(maxI);
        sink.put('\t').put(cntIp).put('\t');
        Numbers.intToIPv4Sink(sink, (int) minIp);
        sink.put('\t');
        Numbers.intToIPv4Sink(sink, (int) maxIp);
        sink.put('\t').put(cntL).put('\t').put(minL).put('\t').put(maxL);
        sink.put('\t').put(cntDt).put('\t');
        DateFormatUtils.appendDateTime(sink, minDt);
        sink.put('\t');
        DateFormatUtils.appendDateTime(sink, maxDt);
        sink.put('\t').put(cntTns).put('\t');
        NanosTimestampDriver.INSTANCE.append(sink, minTns);
        sink.put('\t');
        NanosTimestampDriver.INSTANCE.append(sink, maxTns);
        sink.put('\t').put(cntF).put('\t');
        Numbers.append(sink, minF);
        sink.put('\t');
        Numbers.append(sink, maxF);
        sink.put('\t').put(cntD).put('\t');
        Numbers.append(sink, minD);
        sink.put('\t');
        Numbers.append(sink, maxD);
        sink.put('\t').put(cntDec16).put('\t');
        Decimals.append(minDec16, 4, 2, sink);
        sink.put('\t');
        Decimals.append(maxDec16, 4, 2, sink);
        sink.put('\t').put(cntDec64).put('\t');
        Decimals.append(minDec64, 15, 2, sink);
        sink.put('\t');
        Decimals.append(maxDec64, 15, 2, sink);
        sink.put('\t').put(cntV).put('\t').put(cntS).put('\n');
        return sink.toString();
    }

    private static String expectedRpFullScanAgg() {
        long sumI = 0;
        long sumL = 0;
        long sumPadLen = 0;
        final String padPrefix = "padding_payload_text_to_make_data_chunks_much_larger_than_footer_";
        for (long x = 1; x <= 12_000; x++) {
            if (x % 7 != 0) {
                sumI += (int) (x * 13 - 20_000);
            }
            if (x % 11 != 0) {
                sumL += x * 99_999L - 10_000_000L;
            }
            sumPadLen += padPrefix.length() + Long.toString(x).length();
        }
        return "sum\tsum1\tsum2\n" + sumI + '\t' + sumL + '\t' + sumPadLen + '\n';
    }

    private static String expectedRpMetaAgg() throws Exception {
        final long dateBase = DateFormatUtils.parseUTCDate("2022-01-01T00:00:00.000Z");
        final long tnsBase = NanosFormatUtils.parseNSecUTC("2024-01-01T00:00:00.000000000Z");
        int minBy = Integer.MAX_VALUE, maxBy = Integer.MIN_VALUE;
        int minSh = Integer.MAX_VALUE, maxSh = Integer.MIN_VALUE;
        char minCh = Character.MAX_VALUE, maxCh = 0;
        long cntI = 0, cntIp = 0, cntL = 0, cntDt = 0, cntTns = 0, cntF = 0, cntD = 0, cntDec16 = 0, cntDec64 = 0, cntV = 0, cntS = 0;
        int minI = Integer.MAX_VALUE, maxI = Integer.MIN_VALUE;
        long minIp = Long.MAX_VALUE, maxIp = Long.MIN_VALUE;
        long minL = Long.MAX_VALUE, maxL = Long.MIN_VALUE;
        long minDt = Long.MAX_VALUE, maxDt = Long.MIN_VALUE;
        long minTns = Long.MAX_VALUE, maxTns = Long.MIN_VALUE;
        float minF = Float.POSITIVE_INFINITY, maxF = Float.NEGATIVE_INFINITY;
        double minD = Double.POSITIVE_INFINITY, maxD = Double.NEGATIVE_INFINITY;
        long minDec16 = Long.MAX_VALUE, maxDec16 = Long.MIN_VALUE;
        long minDec64 = Long.MAX_VALUE, maxDec64 = Long.MIN_VALUE;

        for (long x = 1; x <= 12_000; x++) {
            final byte by = (byte) ((x % 200) - 100);
            if (by < minBy) {
                minBy = by;
            }
            if (by > maxBy) {
                maxBy = by;
            }
            final short sh = (short) ((x % 20_000) - 10_000);
            if (sh < minSh) {
                minSh = sh;
            }
            if (sh > maxSh) {
                maxSh = sh;
            }
            final char ch = (char) (65 + (x % 26));
            if (ch < minCh) {
                minCh = ch;
            }
            if (ch > maxCh) {
                maxCh = ch;
            }
            if (x % 7 != 0) {
                cntI++;
                final int v = (int) (x * 13 - 20_000);
                if (v < minI) {
                    minI = v;
                }
                if (v > maxI) {
                    maxI = v;
                }
            }
            if (x % 9 != 0) {
                cntIp++;
                final long ip = (x + 10) & 0xFFFF_FFFFL;
                if (ip < minIp) {
                    minIp = ip;
                }
                if (ip > maxIp) {
                    maxIp = ip;
                }
            }
            if (x % 11 != 0) {
                cntL++;
                final long v = x * 99_999L - 10_000_000L;
                if (v < minL) {
                    minL = v;
                }
                if (v > maxL) {
                    maxL = v;
                }
            }
            if (x % 13 != 0) {
                cntDt++;
                // DATE + n * 86_400_000L adds microseconds before casting back to DATE millis (+86_400 ms per unit).
                final long v = dateBase + (x % 365) * 86_400L;
                if (v < minDt) {
                    minDt = v;
                }
                if (v > maxDt) {
                    maxDt = v;
                }
            }
            if (x % 17 != 0) {
                cntTns++;
                final long v = tnsBase + x * 5_000_000L;
                if (v < minTns) {
                    minTns = v;
                }
                if (v > maxTns) {
                    maxTns = v;
                }
            }
            if (x % 19 != 0) {
                cntF++;
                final float v = (float) ((x % 1_000) - 500.5);
                if (v < minF) {
                    minF = v;
                }
                if (v > maxF) {
                    maxF = v;
                }
            }
            if (x % 23 != 0) {
                cntD++;
                final double v = (x % 2_000) - 1000.25;
                if (v < minD) {
                    minD = v;
                }
                if (v > maxD) {
                    maxD = v;
                }
            }
            if (x % 29 != 0) {
                cntDec16++;
                final long v = ((x % 180) - 90) * 50;
                if (v < minDec16) {
                    minDec16 = v;
                }
                if (v > maxDec16) {
                    maxDec16 = v;
                }
            }
            if (x % 31 != 0) {
                cntDec64++;
                final long v = (x - 5_000) * 100 + (x % 100);
                if (v < minDec64) {
                    minDec64 = v;
                }
                if (v > maxDec64) {
                    maxDec64 = v;
                }
            }
            if (x % 5 != 0) {
                cntV++;
            }
            if (x % 6 != 0) {
                cntS++;
            }
        }

        final StringSink sink = new StringSink();
        sink.put(autoHeader(
                "count", "min", "max",
                "count", "min", "max", "count", "min", "max", "count", "min", "max",
                "count", "min", "max", "count", "min", "max", "count", "min", "max",
                "count", "min", "max", "count", "min", "max", "count", "min", "max",
                "count", "min", "max", "count", "min", "max", "count", "min", "max",
                "count", "count", "count"
        ));
        sink.put(12_000).put("\t0.0\t1.0");
        sink.put('\t').put(12_000).put('\t').put(minBy).put('\t').put(maxBy);
        sink.put('\t').put(12_000).put('\t').put(minSh).put('\t').put(maxSh);
        sink.put('\t').put(12_000).put('\t').put(minCh).put('\t').put(maxCh);
        sink.put('\t').put(cntI).put('\t').put(minI).put('\t').put(maxI);
        sink.put('\t').put(cntIp).put('\t');
        Numbers.intToIPv4Sink(sink, (int) minIp);
        sink.put('\t');
        Numbers.intToIPv4Sink(sink, (int) maxIp);
        sink.put('\t').put(cntL).put('\t').put(minL).put('\t').put(maxL);
        sink.put('\t').put(cntDt).put('\t');
        DateFormatUtils.appendDateTime(sink, minDt);
        sink.put('\t');
        DateFormatUtils.appendDateTime(sink, maxDt);
        sink.put('\t').put(cntTns).put('\t');
        NanosTimestampDriver.INSTANCE.append(sink, minTns);
        sink.put('\t');
        NanosTimestampDriver.INSTANCE.append(sink, maxTns);
        sink.put('\t').put(cntF).put('\t');
        Numbers.append(sink, minF);
        sink.put('\t');
        Numbers.append(sink, maxF);
        sink.put('\t').put(cntD).put('\t');
        Numbers.append(sink, minD);
        sink.put('\t');
        Numbers.append(sink, maxD);
        sink.put('\t').put(cntDec16).put('\t');
        Decimals.append(minDec16, 4, 2, sink);
        sink.put('\t');
        Decimals.append(maxDec16, 4, 2, sink);
        sink.put('\t').put(cntDec64).put('\t');
        Decimals.append(minDec64, 15, 2, sink);
        sink.put('\t');
        Decimals.append(maxDec64, 15, 2, sink);
        sink.put('\t').put(cntV).put('\t').put(cntS).put('\t').put(12_000).put('\n');
        return sink.toString();
    }

    private static void assertZeroTrackedMemory(SqlExecutionContext context) {
        final MemoryTracker tracker = context.getMemoryTracker();
        if (tracker != null) {
            Assert.assertEquals("leaked query tracked memory", 0L, tracker.getUsed());
        }
    }

    private static void copyResourceToRoot(String resourcePath, String targetFileName) throws Exception {
        final java.net.URL url = ParquetMetadataAggregateTest.class.getResource(resourcePath);
        Assert.assertNotNull("missing test resource: " + resourcePath, url);
        Files.copy(java.nio.file.Path.of(url.toURI()), java.nio.file.Path.of(root, targetFileName), StandardCopyOption.REPLACE_EXISTING);
    }

    private void exportTableToParquet(
            String tableName,
            String fileName,
            long rowGroupSize,
            long dataPageSize,
            int compression,
            boolean statisticsEnabled
    ) {
        final int level = compression == ParquetCompression.COMPRESSION_ZSTD ? 1 : 0;
        try (
                Path outPath = new Path().of(root).concat(fileName);
                TableReader reader = getReader(tableName);
                PartitionDescriptor descriptor = new PartitionDescriptor()
        ) {
            PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
            PartitionEncoder.encodeWithOptions(
                    descriptor,
                    outPath,
                    ParquetCompression.packCompressionCodecLevel(compression, level),
                    statisticsEnabled,
                    false,
                    rowGroupSize,
                    dataPageSize,
                    ParquetVersion.PARQUET_VERSION_V1,
                    0.0
            );
        }
    }

    private PlanAnalysis runAndVerifyWithMetrics(String sql, String expected) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = select(sql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            return metrics.metrics();
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
            assertZeroTrackedMemory(sqlExecutionContext);
        }
    }
}
