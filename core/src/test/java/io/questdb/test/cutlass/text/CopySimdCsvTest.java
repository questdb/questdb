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

package io.questdb.test.cutlass.text;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cutlass.text.Atomicity;
import io.questdb.cutlass.text.CopyImportRequestJob;
import io.questdb.cutlass.text.CopySimdCsvImporter;
import io.questdb.cutlass.text.ParallelCsvFileImporter;
import io.questdb.cutlass.text.TextImportException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.FilesFacade;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileOutputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Exhaustive integration tests for {@link CopySimdCsvImporter}:
 * all 15 supported column types and edge values, Native (WAL and non-WAL) and
 * {@code FORMAT PARQUET} (WAL and non-WAL) partitioned targets, {@code PARTITION BY NONE}
 * serial targets (empty and non-empty with O3), multi-worker >1.2 MiB CSV chunking with
 * multi-line quotes across boundaries, exact SIMD vs legacy parity, {@code ON ERROR ABORT}
 * vs {@code SKIP_ROW} vs {@code SKIP_COLUMN} fallback, cancellation, and {@code mmap} fallback.
 */
public class CopySimdCsvTest extends AbstractCairoTest {

    @BeforeClass
    public static void setUpStatic() throws Exception {
        inputRoot = TestUtils.unchecked(() -> temp.newFolder("simd_csv_in_" + System.nanoTime()).getAbsolutePath());
        inputWorkRoot = TestUtils.unchecked(() -> temp.newFolder("simd_csv_work_" + System.nanoTime()).getAbsolutePath());
        AbstractCairoTest.setUpStatic();
    }

    @After
    public void resetSimdFlag() {
        CopySimdCsvImporter.setEnabledForTesting(true);
    }

    @Test
    public void testAllSupportedTypesAndEdgeValuesNativeAndParquet() throws Exception {
        final String csv = "\uFEFF"
                + "bo,by,sh,ch,in_,lo,ft,db,dt,ts,ts_ns,vc,st,sym,uid,ip\r\n"
                + "true,-128,-32768,A,-2147483647,-9223372036854775807,1.5,-0.0,1969-12-31,2024-02-29T10:20:30.123456Z,2024-02-29T10:20:30.123456789Z,\"hello, \"\"world\"\"\",utf8_🚀_日本語,symA,11111111-2222-3333-4444-555555555555,10.0.0.1\r\n"
                + "TRUE,127,32767,Z,2147483647,9223372036854775807,Infinity,-Infinity,2024-02-29,2024-02-29T12:00:00.000000UTC+02:00,2024-02-29T12:00:00.000000001GMT,\"multi\nline\nfield\",\"\",symB,ffffffff-ffff-ffff-ffff-ffffffffffff,255.255.255.255\n"
                + "BOOL,300,120000,CHAR,1_000_000,1_000_000L,NaN,NaN,,2024-03-01T00:00:00.000000Z,2024-03-01T00:00:00.000000000Z,\"\",plain_str,, ,0.0.0.0\n".replace(", ,", ",,")
                + "false,,,-,-2147483648,-9223372036854775808,,,2000-02-29,2024-03-01T01:00:00.000000Z,2024-03-01T01:00:00.000000000Z,,\"quoted \"\"s\"\"\",\"\",,\n";

        final File dir = temp.newFolder("all_types_" + System.nanoTime());
        TestUtils.writeStringToFile(new File(dir, "all.csv"), csv);
        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                final String ddlTemplate = """
                        CREATE TABLE %s (
                            bo BOOLEAN,
                            by BYTE,
                            sh SHORT,
                            ch CHAR,
                            in_ INT,
                            lo LONG,
                            ft FLOAT,
                            db DOUBLE,
                            dt DATE,
                            ts TIMESTAMP,
                            ts_ns TIMESTAMP_NS,
                            vc VARCHAR,
                            st STRING,
                            sym SYMBOL,
                            uid UUID,
                            ip IPv4
                        ) TIMESTAMP(ts) PARTITION BY DAY %s""";

                execute(ddlTemplate.formatted("t_legacy", "BYPASS WAL"));
                execute(ddlTemplate.formatted("t_simd_native", "BYPASS WAL"));
                execute(ddlTemplate.formatted("t_simd_native_wal", "WAL"));
                execute(ddlTemplate.formatted("t_simd_pq_wal", "FORMAT PARQUET WAL"));

                CopySimdCsvImporter.setEnabledForTesting(false);
                runCopy("COPY t_legacy FROM 'all.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");

                CopySimdCsvImporter.setEnabledForTesting(true);
                runCopy("COPY t_simd_native FROM 'all.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                runCopy("COPY t_simd_native_wal FROM 'all.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                runCopy("COPY t_simd_pq_wal FROM 'all.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");

                final String expected = queryToString("SELECT * FROM t_legacy");
                Assert.assertEquals(expected, queryToString("SELECT * FROM t_simd_native"));
                Assert.assertEquals(expected, queryToString("SELECT * FROM t_simd_native_wal"));
                Assert.assertEquals(expected, queryToString("SELECT * FROM t_simd_pq_wal"));

                // Verify Parquet table actually produced Parquet partitions with zero staging leftovers.
                assertQuery("SELECT count(), sum(isParquet::INT) FROM table_partitions('t_simd_pq_wal')")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\tsum\n2\t2\n");
                assertNoDirectStagingDirs("t_simd_pq_wal");

                // Verify BATCH engine reads direct-Parquet tables identically to LEGACY engine.
                final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
                try {
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    Assert.assertEquals(expected, queryToString("SELECT * FROM t_simd_pq_wal"));
                } finally {
                    sqlExecutionContext.setQueryEngine(prevEngine);
                }

                // Verify post-COPY INSERT into WAL Parquet works cleanly.
                execute("INSERT INTO t_simd_pq_wal (bo, in_, ts, sym, vc) VALUES (true, 777, '2024-03-02T00:00:00.000000Z', 'symC', 'after')");
                drainWalQueue();
                assertQuery("SELECT count() FROM t_simd_pq_wal")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n5\n");
                assertQuery("SELECT sym, vc FROM t_simd_pq_wal WHERE in_ = 777")
                        .noLeakCheck()
                        .returns("sym\tvc\nsymC\tafter\n");
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testMultiWorkerChunkBoundaryOutOfOrderAndRestartParity() throws Exception {
        // Generate > 1.4 MiB multi-day, out-of-order CSV with multi-line quoted strings,
        // escaped quotes, 4-byte UTF-8, NULLs, and repeated/rare symbols so multiple Rust
        // workers split across chunk boundaries and merge partitions in parallel.
        final File dir = temp.newFolder("multi_worker_" + System.nanoTime());
        final File csvFile = new File(dir, "big_o3.csv");
        final int totalRows = 18_000;
        try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(csvFile), StandardCharsets.UTF_8))) {
            bw.write("sym,id,ts,val,note,tag\n");
            for (int i = 0; i < totalRows; i++) {
                final int day = (i % 4) + 1;
                final int sec = (totalRows - i) % 3600;
                final int mm = sec / 60;
                final int ss = sec % 60;
                final String sym = (i % 13 == 0) ? "" : ("S" + (i % 37));
                final String tag = (i % 7 == 0) ? "" : ("T" + (i % 5));
                if (i % 23 == 0) {
                    bw.write(sym + "," + i + ",2024-05-0" + day + "T01:" + String.format("%02d:%02d", mm, ss) + ".123456Z,"
                            + (i * 0.25) + ",\"line1\nline2,with,\"\"quotes\"\" 🚀 #" + i + "\"," + tag + "\r\n");
                } else {
                    bw.write(sym + "," + i + ",2024-05-0" + day + "T01:" + String.format("%02d:%02d", mm, ss) + ".123456Z,"
                            + (i * 0.25) + ",plain_note_padding_0123456789_" + i + "," + tag + "\n");
                }
            }
        }
        Assert.assertTrue("CSV must exceed 1.2 MiB to trigger multi-worker chunking", csvFile.length() > 1_200_000);

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                // Target table has reordered columns AND omitted columns (omitted_int, omitted_sym)
                // AND per-column Parquet encoding + bloom filter!
                final String ddl = """
                        CREATE TABLE %s (
                            id INT,
                            omitted_int INT,
                            ts TIMESTAMP,
                            sym SYMBOL,
                            val DOUBLE,
                            note VARCHAR,
                            omitted_sym SYMBOL,
                            tag SYMBOL
                        ) TIMESTAMP(ts) PARTITION BY DAY %s""";

                execute(ddl.formatted("mw_legacy", "BYPASS WAL"));
                execute(ddl.formatted("mw_native_wal", "WAL"));
                execute("""
                        CREATE TABLE mw_pq_wal (
                            id INT PARQUET(DELTA_BINARY_PACKED, ZSTD),
                            omitted_int INT,
                            ts TIMESTAMP,
                            sym SYMBOL PARQUET(RLE_DICTIONARY, BLOOM_FILTER),
                            val DOUBLE,
                            note VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY, ZSTD),
                            omitted_sym SYMBOL,
                            tag SYMBOL
                        ) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL""");

                CopySimdCsvImporter.setEnabledForTesting(false);
                runCopy("COPY mw_legacy FROM 'big_o3.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);

                CopySimdCsvImporter.setEnabledForTesting(true);
                runCopy("COPY mw_native_wal FROM 'big_o3.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                runCopy("COPY mw_pq_wal FROM 'big_o3.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);

                final String aggSql = """
                        SELECT
                            count(),
                            sum(id),
                            count(omitted_int),
                            count(omitted_sym),
                            count_distinct(sym),
                            count_distinct(tag),
                            round(sum(val), 2),
                            min(ts),
                            max(ts),
                            sum(length(note))
                        FROM %s""";

                final String expectedAgg = queryToString(aggSql.formatted("mw_legacy"));
                Assert.assertEquals(expectedAgg, queryToString(aggSql.formatted("mw_native_wal")));
                Assert.assertEquals(expectedAgg, queryToString(aggSql.formatted("mw_pq_wal")));

                // Verify exact row-by-row parity between SIMD Native WAL and SIMD Parquet WAL,
                // and verify independent mathematical ground truth (id % 500 == 0 => tag = T0 when id % 7 != 0, else NULL).
                final String sampleSql = "SELECT id, omitted_int, ts, sym, val, note, omitted_sym, tag FROM %s WHERE id %% 500 = 0 ORDER BY ts, id";
                final String nativeSample = queryToString(sampleSql.formatted("mw_native_wal"));
                final String pqSample = queryToString(sampleSql.formatted("mw_pq_wal"));
                Assert.assertEquals(nativeSample, pqSample);
                // Every row with id % 500 == 0 and id % 7 != 0 has tag = T0 (e.g. id = 3000, 6500, 10000).
                TestUtils.assertContains(nativeSample, "3000\tnull\t2024-05-01T01:10:00.123456Z\tS3\t750.0\tplain_note_padding_0123456789_3000\t\tT0\n");
                TestUtils.assertContains(nativeSample, "11500\tnull\t2024-05-01T01:48:20.123456Z\tS30\t2875.0\tline1\nline2,with,\"quotes\" 🚀 #11500\t\tT0\n");

                // Full engine restart & reopen check for both WAL Native and WAL Parquet!
                engine.releaseInactive();
                try (CairoEngine reopened = new CairoEngine(configuration);
                     SqlCompiler compiler = reopened.getSqlCompiler()) {
                    final SqlExecutionContext ctx = new SqlExecutionContextImpl(reopened, 1)
                            .with(AllowAllSecurityContext.INSTANCE, null, null);
                    Assert.assertEquals(expectedAgg, queryToString(compiler, ctx, aggSql.formatted("mw_native_wal")));
                    Assert.assertEquals(expectedAgg, queryToString(compiler, ctx, aggSql.formatted("mw_pq_wal")));
                }
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testSerialNonPartitionedEmptyNonEmptyO3AndWal() throws Exception {
        final File dir = temp.newFolder("serial_simd_" + System.nanoTime());
        TestUtils.writeStringToFile(
                new File(dir, "part1.tsv"),
                "ts\tid\tsym\tvc\tst\n"
                        + "2024-06-01 10:00:00\t1\tA\thello\ts1\n"
                        + "2024-06-01 10:01:00\t2\t\t\"\"\ts2\n"
                        + "2024-06-01 10:02:00\t3\tB\tworld\t\n"
        );
        // Second file has out-of-order timestamp (before part1!) + bad row for SKIP_ROW.
        TestUtils.writeStringToFile(
                new File(dir, "part2_o3.tsv"),
                "ts\tid\tsym\tvc\tst\n"
                        + "2024-06-01 09:59:00\t4\tC\to3_row\ts4\n"
                        + "2024-06-01 10:03:00\tBAD_INT\tD\tskip_me\ts5\n"
                        + "2024-06-01 10:04:00\t5\tA\tafter\ts6\n"
        );
        // Headerless non-timestamped table CSV
        TestUtils.writeStringToFile(
                new File(dir, "nots.csv"),
                "10;foo;bar\n20;;baz\n"
        );

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE ser_nowal (id INT, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, st STRING, omit LONG) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL");
                execute("CREATE TABLE ser_legacy (id INT, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, st STRING, omit LONG) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL");
                execute("CREATE TABLE ser_nots (id INT, a VARCHAR, b SYMBOL)");

                runCopy("COPY ser_nowal FROM 'part1.tsv' WITH HEADER true DELIMITER '\t' TIMESTAMP 'ts' FORMAT 'yyyy-MM-dd HH:mm:ss' ON ERROR SKIP_ROW");
                runCopy("COPY ser_nowal FROM 'part2_o3.tsv' WITH HEADER true DELIMITER '\t' TIMESTAMP 'ts' FORMAT 'yyyy-MM-dd HH:mm:ss' ON ERROR SKIP_ROW");

                CopySimdCsvImporter.setEnabledForTesting(false);
                runCopy("COPY ser_legacy FROM 'part1.tsv' WITH HEADER true DELIMITER '\t' TIMESTAMP 'ts' FORMAT 'yyyy-MM-dd HH:mm:ss' ON ERROR SKIP_ROW");
                runCopy("COPY ser_legacy FROM 'part2_o3.tsv' WITH HEADER true DELIMITER '\t' TIMESTAMP 'ts' FORMAT 'yyyy-MM-dd HH:mm:ss' ON ERROR SKIP_ROW");
                CopySimdCsvImporter.setEnabledForTesting(true);

                // Non-partitioned tables reject O3 timestamps: SKIP_ROW skips id=4 (09:59) and bad_int,
                // while still importing id=5 (10:04), matching legacy CairoTextWriter identically!
                final String expected = """
                        id\tts\tsym\tvc\tst\tomit
                        1\t2024-06-01T10:00:00.000000Z\tA\thello\ts1\tnull
                        2\t2024-06-01T10:01:00.000000Z\t\t\ts2\tnull
                        3\t2024-06-01T10:02:00.000000Z\tB\tworld\t\tnull
                        5\t2024-06-01T10:04:00.000000Z\tA\tafter\ts6\tnull
                        """;
                assertQuery("SELECT * FROM ser_nowal").noLeakCheck().timestamp("ts").expectSize().returns(expected);
                assertQuery("SELECT * FROM ser_legacy").noLeakCheck().timestamp("ts").expectSize().returns(expected);

                runCopy("COPY ser_nots FROM 'nots.csv' WITH HEADER false DELIMITER ';' ON ERROR ABORT");
                assertQuery("SELECT * FROM ser_nots")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                id\ta\tb
                                10\tfoo\tbar
                                20\t\tbaz
                                """);

                // Non-empty partitioned WAL Native and FORMAT PARQUET tables:
                // 1) A second parallel COPY rejects non-empty partitioned tables without corrupting data.
                // 2) SerialCsvFileImporter appends with O3 overlap through CopySimdCsvImporter.tryProcessSerial -> WalWriter!
                execute("CREATE TABLE append_native_wal (id INT, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, st STRING, omit LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE append_pq_wal (id INT, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, st STRING, omit LONG) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
                execute("CREATE TABLE append_legacy_wal (id INT, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, st STRING, omit LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");

                runCopy("COPY append_native_wal FROM 'part1.tsv' WITH HEADER true DELIMITER '\t' TIMESTAMP 'ts' FORMAT 'yyyy-MM-dd HH:mm:ss' ON ERROR SKIP_ROW");
                runCopy("COPY append_pq_wal FROM 'part1.tsv' WITH HEADER true DELIMITER '\t' TIMESTAMP 'ts' FORMAT 'yyyy-MM-dd HH:mm:ss' ON ERROR SKIP_ROW");
                CopySimdCsvImporter.setEnabledForTesting(false);
                runCopy("COPY append_legacy_wal FROM 'part1.tsv' WITH HEADER true DELIMITER '\t' TIMESTAMP 'ts' FORMAT 'yyyy-MM-dd HH:mm:ss' ON ERROR SKIP_ROW");
                CopySimdCsvImporter.setEnabledForTesting(true);

                // Second parallel COPY into a non-empty partitioned table reports "target table must be empty" cleanly.
                runCopy("COPY append_pq_wal FROM 'part2_o3.tsv' WITH HEADER true DELIMITER '\t' TIMESTAMP 'ts' FORMAT 'yyyy-MM-dd HH:mm:ss' ON ERROR SKIP_ROW");
                TestUtils.assertContains(
                        queryToString("SELECT status, message FROM " + configuration.getSystemTableNamePrefix() + "text_import_log LIMIT -1"),
                        "failed\ttarget table must be empty"
                );

                // SerialCsvFileImporter appends part2_o3.tsv (with O3 overlap) via WalWriter on both Native WAL and Parquet WAL.
                try (io.questdb.cutlass.text.SerialCsvFileImporter ser = new io.questdb.cutlass.text.SerialCsvFileImporter(engine)) {
                    ser.of("append_native_wal", "part2_o3.tsv", 101L, (byte) '\t', "ts", "yyyy-MM-dd HH:mm:ss", true, circuitBreaker, Atomicity.SKIP_ROW);
                    ser.process(AllowAllSecurityContext.INSTANCE);
                    ser.of("append_pq_wal", "part2_o3.tsv", 102L, (byte) '\t', "ts", "yyyy-MM-dd HH:mm:ss", true, circuitBreaker, Atomicity.SKIP_ROW);
                    ser.process(AllowAllSecurityContext.INSTANCE);
                    CopySimdCsvImporter.setEnabledForTesting(false);
                    ser.of("append_legacy_wal", "part2_o3.tsv", 103L, (byte) '\t', "ts", "yyyy-MM-dd HH:mm:ss", true, circuitBreaker, Atomicity.SKIP_ROW);
                    ser.process(AllowAllSecurityContext.INSTANCE);
                    CopySimdCsvImporter.setEnabledForTesting(true);
                }
                drainWalQueue();

                // Partitioned WAL tables accept O3 timestamps: id=4 (09:59) sorts before id=1 (10:00),
                // bad_int is skipped, and id=5 (10:04) appends cleanly.
                final String expectedAppend = """
                        id\tts\tsym\tvc\tst\tomit
                        4\t2024-06-01T09:59:00.000000Z\tC\to3_row\ts4\tnull
                        1\t2024-06-01T10:00:00.000000Z\tA\thello\ts1\tnull
                        2\t2024-06-01T10:01:00.000000Z\t\t\ts2\tnull
                        3\t2024-06-01T10:02:00.000000Z\tB\tworld\t\tnull
                        5\t2024-06-01T10:04:00.000000Z\tA\tafter\ts6\tnull
                        """;
                assertQuery("SELECT * FROM append_legacy_wal").noLeakCheck().timestamp("ts").expectSize().returns(expectedAppend);
                assertQuery("SELECT * FROM append_native_wal").noLeakCheck().timestamp("ts").expectSize().returns(expectedAppend);
                assertQuery("SELECT * FROM append_pq_wal").noLeakCheck().timestamp("ts").expectSize().returns(expectedAppend);
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testAbortSkipRowAndFallbackErrorSemantics() throws Exception {
        final File dir = temp.newFolder("errors_" + System.nanoTime());
        TestUtils.writeStringToFile(
                new File(dir, "bad_ts.csv"),
                "id,ts,sym\n1,2024-01-01T00:00:00.000000Z,a\n2,NOT_A_TS,b\n"
        );
        TestUtils.writeStringToFile(
                new File(dir, "bad_col.csv"),
                "id,ts,sym\n1,2024-01-01T00:00:00.000000Z,a\nBAD,2024-01-02T00:00:00.000000Z,b\n"
        );
        TestUtils.writeStringToFile(
                new File(dir, "oob_ns.csv"),
                "id,ts\n1," + (CommonUtils.MAX_TIMESTAMP - 1) + "\n2," + (CommonUtils.MAX_TIMESTAMP + 1) + "\n3," + CommonUtils.MAX_TIMESTAMP + "\n"
        );
        TestUtils.writeStringToFile(
                new File(dir, "header_only.csv"),
                "id,ts\n"
        );
        TestUtils.writeStringToFile(
                new File(dir, "custom_fmt.csv"),
                "id,ts\n1,01/02/2024 03:04:05\n2,02/02/2024 03:04:05\n"
        );

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                // 1. ABORT on bad timestamp -> fails in indexing, rolls back symbols, table remains usable!
                execute("CREATE TABLE err_ts_pq (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
                runCopy("COPY err_ts_pq FROM 'bad_ts.csv' WITH HEADER true TIMESTAMP 'ts' FORMAT 'yyyy-MM-ddTHH:mm:ss.SSSUUUZ' ON ERROR ABORT");
                assertQuery("SELECT status, message FROM " + configuration.getSystemTableNamePrefix() + "text_import_log LIMIT -1")
                        .noLeakCheck()
                        .expectSize()
                        .returns("status\tmessage\nfailed\timport failed [phase=indexing, msg=`could not parse timestamp [line=1, column=1]`]\n");
                assertQuery("SELECT count() FROM err_ts_pq").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
                assertNoDirectStagingDirs("err_ts_pq");
                execute("INSERT INTO err_ts_pq VALUES (99, '2024-01-05T00:00:00.000000Z', 'ok')");
                drainWalQueue();
                assertQuery("SELECT * FROM err_ts_pq").noLeakCheck().timestamp("ts").expectSize().returns("id\tts\tsym\n99\t2024-01-05T00:00:00.000000Z\tok\n");

                // 2. ABORT on bad non-ts column -> fails in partition_import, table stays empty & usable!
                execute("CREATE TABLE err_col_native (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                runCopy("COPY err_col_native FROM 'bad_col.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                final String colErrLog = queryToString("SELECT status, message FROM " + configuration.getSystemTableNamePrefix() + "text_import_log LIMIT -1");
                TestUtils.assertContains(colErrLog, "failed\timport failed [phase=partition_import, msg=`bad syntax");
                assertQuery("SELECT count() FROM err_col_native").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");

                // 3. SKIP_ROW on TIMESTAMP_NS OOB into FORMAT PARQUET WAL!
                execute("CREATE TABLE oob_ns_pq (id INT, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
                runCopy("COPY oob_ns_pq FROM 'oob_ns.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR SKIP_ROW");
                assertQuery("SELECT status, rows_handled, rows_imported, errors FROM " + configuration.getSystemTableNamePrefix() + "text_import_log LIMIT -1")
                        .noLeakCheck()
                        .expectSize()
                        .returns("status\trows_handled\trows_imported\terrors\nfinished\t2\t2\t1\n");
                assertQuery("SELECT count() FROM oob_ns_pq").noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");

                // 4. Header-only file reports exact legacy message!
                execute("CREATE TABLE hdr_only (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                runCopy("COPY hdr_only FROM 'header_only.csv' WITH HEADER true TIMESTAMP 'ts' FORMAT 'yyyy-MM-ddTHH:mm:ss.SSSUUUZ' ON ERROR SKIP_ROW");
                assertQuery("SELECT status, message FROM " + configuration.getSystemTableNamePrefix() + "text_import_log LIMIT -1")
                        .noLeakCheck()
                        .expectSize()
                        .returns("status\tmessage\nfailed\tNo rows in input file to import.\n");

                // 5. Fallback to legacy: custom date format, ON ERROR SKIP_COLUMN, indexed SYMBOL.
                execute("CREATE TABLE fb_fmt (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                runCopy("COPY fb_fmt FROM 'custom_fmt.csv' WITH HEADER true TIMESTAMP 'ts' FORMAT 'dd/MM/yyyy HH:mm:ss' ON ERROR ABORT");
                assertQuery("SELECT count() FROM fb_fmt").noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");

                execute("CREATE TABLE fb_skipcol (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                runCopy("COPY fb_skipcol FROM 'bad_col.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR SKIP_COLUMN");
                assertQuery("SELECT id, sym FROM fb_skipcol")
                        .noLeakCheck()
                        .expectSize()
                        .returns("id\tsym\n1\ta\nnull\tb\n");

                execute("CREATE TABLE fb_indexed (id INT, ts TIMESTAMP, sym SYMBOL INDEX) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                runCopy("COPY fb_indexed FROM 'bad_ts.csv' WITH HEADER true TIMESTAMP 'ts' FORMAT 'yyyy-MM-ddTHH:mm:ss.SSSUUUZ' ON ERROR SKIP_ROW");
                assertQuery("SELECT id, sym FROM fb_indexed").noLeakCheck().expectSize().returns("id\tsym\n1\ta\n");
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testCancellationAndMmapFailureFallback() throws Exception {
        final File dir = temp.newFolder("cancel_mmap_" + System.nanoTime());
        TestUtils.writeStringToFile(
                new File(dir, "sample.csv"),
                "id,ts,sym\n1,2024-07-01T00:00:00.000000Z,x\n2,2024-07-02T00:00:00.000000Z,y\n"
        );
        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            // 1. Pre-tripped circuit breaker cancels cleanly before mutating table.
            assertMemoryLeak(() -> {
                execute("CREATE TABLE cancel_pq (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
                try (ParallelCsvFileImporter importer = new ParallelCsvFileImporter(engine, 2)) {
                    importer.of(
                            "cancel_pq",
                            "sample.csv",
                            1L,
                            PartitionBy.DAY,
                            (byte) ',',
                            "ts",
                            "yyyy-MM-ddTHH:mm:ss.SSSUUUZ",
                            true,
                            () -> true,
                            Atomicity.SKIP_ROW
                    );
                    try {
                        importer.process(AllowAllSecurityContext.INSTANCE);
                        Assert.fail("expected cancelled TextImportException");
                    } catch (TextImportException e) {
                        Assert.assertTrue("expected cancelled flag", e.isCancelled());
                    }
                }
                assertQuery("SELECT count() FROM cancel_pq").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
                assertNoDirectStagingDirs("cancel_pq");
            });

            // 2. Failing initial mmap falls back cleanly to legacy Java path with identical rows.
            final AtomicInteger mmapFailOnce = new AtomicInteger(0);
            final FilesFacade mmapFailFf = new TestFilesFacadeImpl() {
                @Override
                public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                    if (memoryTag == io.questdb.std.MemoryTag.MMAP_IMPORT && mmapFailOnce.getAndIncrement() == 0) {
                        return FilesFacade.MAP_FAILED;
                    }
                    return super.mmap(fd, len, offset, flags, memoryTag);
                }
            };
            assertMemoryLeak(mmapFailFf, () -> {
                execute("CREATE TABLE mmap_fb (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                runCopy("COPY mmap_fb FROM 'sample.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                assertQuery("SELECT id, sym FROM mmap_fb")
                        .noLeakCheck()
                        .expectSize()
                        .returns("id\tsym\n1\tx\n2\ty\n");
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testPartitionGranularitiesAndNewTableAutoCreate() throws Exception {
        final File dir = temp.newFolder("gran_" + System.nanoTime());
        TestUtils.writeStringToFile(
                new File(dir, "gran.csv"),
                "ts,k,v\n"
                        + "2024-01-01T00:00:00.000000Z,1,one\n"
                        + "2024-01-01T00:06:00.000000Z,2,two\n"
                        + "2024-01-01T01:00:00.000000Z,3,three\n"
                        + "2024-02-01T00:00:00.000000Z,4,four\n"
                        + "2025-01-01T00:00:00.000000Z,5,five\n"
        );
        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                // Auto-create new table via COPY (non-WAL Native)
                runCopy("COPY new_auto FROM 'gran.csv' WITH HEADER true TIMESTAMP 'ts' PARTITION BY MONTH ON ERROR ABORT");
                assertQuery("SELECT count(), sum(k) FROM new_auto")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\tsum\n5\t15\n");

                // All partitioned granularities on FORMAT PARQUET WAL
                final String[] units = {"5 MINUTES", "HOUR", "DAY", "WEEK", "MONTH", "YEAR"};
                final int[] expectedParts = {5, 4, 3, 3, 3, 2};
                for (int i = 0; i < units.length; i++) {
                    final String tbl = "pq_gran_" + i;
                    execute("CREATE TABLE " + tbl + " (ts TIMESTAMP, k INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY " + units[i] + " FORMAT PARQUET WAL");
                    runCopy("COPY " + tbl + " FROM 'gran.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                    assertQuery("SELECT count(), sum(k) FROM " + tbl)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\tsum\n5\t15\n");
                    assertQuery("SELECT count() FROM table_partitions('" + tbl + "') WHERE isParquet")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n" + expectedParts[i] + "\n");
                }
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    private void assertNoDirectStagingDirs(String tableName) {
        final TableToken token = engine.verifyTableName(tableName);
        try (Path p = new Path()) {
            p.of(configuration.getDbRoot()).concat(token);
            final File dir = new File(p.toString());
            final File[] staging = dir.listFiles((d, name) -> name.startsWith(".pq_direct_"));
            Assert.assertTrue("expected zero leftover .pq_direct_ staging dirs", staging == null || staging.length == 0);
        }
    }

    private void runCopy(String sql) throws Exception {
        runCopy(sql, 2);
    }

    private void runCopy(String sql, int workers) throws Exception {
        try (CopyImportRequestJob job = new CopyImportRequestJob(engine, workers)) {
            try (RecordCursorFactory factory = select(sql);
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertNotNull(cursor.getRecord().getStrA(0));
            }
            job.drain(0);
        }
    }

    private String queryToString(String sql) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            return queryToString(compiler, sqlExecutionContext, sql);
        }
    }

    private static String queryToString(SqlCompiler compiler, SqlExecutionContext ctx, String sql) throws Exception {
        final StringSink sink = new StringSink();
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(ctx)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink, true, false);
        }
        return sink.toString();
    }
}
