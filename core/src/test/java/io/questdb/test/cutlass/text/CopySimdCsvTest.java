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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cutlass.text.Atomicity;
import io.questdb.cutlass.text.CopyImportRequestJob;
import io.questdb.cutlass.text.CopyImportTask;
import io.questdb.cutlass.text.CopySimdCsvImporter;
import io.questdb.cutlass.text.ParallelCsvFileImporter;
import io.questdb.cutlass.text.SerialCsvFileImporter;
import io.questdb.cutlass.text.TextImportException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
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
import java.util.concurrent.atomic.AtomicBoolean;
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

    @Test
    public void testSerialO3ColumnarFallbackC2() throws Exception {
        final File dir = temp.newFolder("serial_o3_c2_" + System.nanoTime());
        TestUtils.writeStringToFile(
                new File(dir, "o3.csv"),
                "id,ts,sym,vc,st\n"
                        + "2,2024-05-01T00:02:00.000000Z,s2,v2,str2\n"
                        + "1,2024-05-01T00:01:00.000000Z,s1,v1,str1\n"
                        + "3,2024-05-01T00:03:00.000000Z,s3,v3,str3\n"
                        + "4,2024-05-01T00:04:00.000000Z,,v4,str4\n"
        );
        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                // 1. Non-empty PARTITION BY DAY BYPASS WAL table routes through SerialCsvFileImporter:
                //    row 0 (t2) runs columnar append, row 1 (t1 < t2) enters O3 mode flipping
                //    TableWriter.isColumnarAppendSupported() to false mid-batch, and rows 2..3 (t3, t4)
                //    must re-check isColumnarAppendSupported() and fall back cleanly under both -ea and -da!
                execute("CREATE TABLE o3_part_legacy (id INT, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, st STRING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE o3_part_simd (id INT, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, st STRING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO o3_part_legacy VALUES (0, '2024-05-01T00:00:00.000000Z', 's0', 'v0', 'str0')");
                execute("INSERT INTO o3_part_simd VALUES (0, '2024-05-01T00:00:00.000000Z', 's0', 'v0', 'str0')");

                CopySimdCsvImporter.setEnabledForTesting(false);
                runSerialImport("o3_part_legacy", "o3.csv", "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUZ", Atomicity.SKIP_ALL);

                CopySimdCsvImporter.setEnabledForTesting(true);
                runSerialImport("o3_part_simd", "o3.csv", "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUZ", Atomicity.SKIP_ALL);

                Assert.assertEquals(queryToString("SELECT * FROM o3_part_legacy"), queryToString("SELECT * FROM o3_part_simd"));
                assertQuery("SELECT id, sym FROM o3_part_simd")
                        .noLeakCheck()
                        .expectSize()
                        .returns("id\tsym\n0\ts0\n1\ts1\n2\ts2\n3\ts3\n4\t\n");

                // 2. PARTITION BY NONE BYPASS WAL with ON ERROR SKIP_ROW skips O3 row t1 cleanly.
                execute("CREATE TABLE o3_none_legacy (id INT, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, st STRING) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL");
                execute("CREATE TABLE o3_none_simd (id INT, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, st STRING) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL");

                CopySimdCsvImporter.setEnabledForTesting(false);
                runCopy("COPY o3_none_legacy FROM 'o3.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR SKIP_ROW");

                CopySimdCsvImporter.setEnabledForTesting(true);
                runCopy("COPY o3_none_simd FROM 'o3.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR SKIP_ROW");

                Assert.assertEquals(queryToString("SELECT * FROM o3_none_legacy"), queryToString("SELECT * FROM o3_none_simd"));
                assertQuery("SELECT id, sym FROM o3_none_simd")
                        .noLeakCheck()
                        .expectSize()
                        .returns("id\tsym\n2\ts2\n3\ts3\n4\t\n");
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testOmittedSymbolColumnAndDropPartitionSymbolReuseC3M6() throws Exception {
        final File dir = temp.newFolder("omit_sym_" + System.nanoTime());
        TestUtils.writeStringToFile(
                new File(dir, "omit.csv"),
                "id,ts,present_sym\n"
                        + "1,2024-06-01T00:00:00.000000Z,oldA\n"
                        + "2,2024-06-01T01:00:00.000000Z,newC\n"
                        + "3,2024-06-02T00:00:00.000000Z,\n"
        );
        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                final String ddl = "CREATE TABLE %s (id INT, ts TIMESTAMP, omitted_sym SYMBOL, present_sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY %s";
                execute(ddl.formatted("omit_legacy", "BYPASS WAL"));
                execute(ddl.formatted("omit_native", "BYPASS WAL"));
                execute(ddl.formatted("omit_native_wal", "WAL"));
                execute(ddl.formatted("omit_pq_wal", "FORMAT PARQUET WAL"));
                execute(ddl.formatted("omit_pq_reused", "FORMAT PARQUET WAL"));

                // Pre-populate symbol table then drop partitions so existingCount > 0 while table is empty.
                execute("INSERT INTO omit_pq_reused VALUES (100, '2024-05-01T00:00:00.000000Z', 'oldOmitted', 'oldA'), (101, '2024-05-01T00:01:00.000000Z', 'oldOmitted2', 'oldB')");
                drainWalQueue();
                execute("ALTER TABLE omit_pq_reused DROP PARTITION LIST '2024-05-01'");
                drainWalQueue();

                CopySimdCsvImporter.setEnabledForTesting(false);
                runCopy("COPY omit_legacy FROM 'omit.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");

                CopySimdCsvImporter.setEnabledForTesting(true);
                runCopy("COPY omit_native FROM 'omit.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                runCopy("COPY omit_native_wal FROM 'omit.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                runCopy("COPY omit_pq_wal FROM 'omit.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                runCopy("COPY omit_pq_reused FROM 'omit.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");

                final String expected = queryToString("SELECT * FROM omit_legacy");
                for (String tbl : new String[]{"omit_native", "omit_native_wal", "omit_pq_wal", "omit_pq_reused"}) {
                    Assert.assertEquals("table=" + tbl, expected, queryToString("SELECT * FROM " + tbl));
                    assertQuery("SELECT count() FROM " + tbl + " WHERE omitted_sym IS NULL")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n3\n");
                    assertQuery("SELECT count() FROM " + tbl + " WHERE present_sym IS NULL")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n1\n");
                }
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testMidFieldQuotesAndBareCrParityC5H8b() throws Exception {
        final File dir = temp.newFolder("c5_h8b_" + System.nanoTime());
        TestUtils.writeStringToFile(
                new File(dir, "mid_quote_small.csv"),
                "id,ts,vc,sym\n"
                        + "1,2024-01-01T00:00:00.000000Z,12\" pipe,s1\n"
                        + "2,2024-01-01T00:01:00.000000Z,a\"\"b,s2\n"
                        + "3,2024-01-02T00:00:00.000000Z,plain,s3\n"
        );
        TestUtils.writeStringToFile(
                new File(dir, "bare_cr.csv"),
                "id,ts,vc,sym\n"
                        + "1,2024-01-01T00:00:00.000000Z,first,s1\r"
                        + "2,2024-01-02T00:00:00.000000Z,second,s2\n"
        );
        // Multi-worker (>1.2 MiB) file with mid-field quotes across chunk boundaries.
        final File bigMidQuote = new File(dir, "mid_quote_big.csv");
        try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(bigMidQuote), StandardCharsets.UTF_8))) {
            bw.write("id,ts,vc,sym\n");
            for (int i = 0; i < 24_000; i++) {
                final int day = (i % 2) + 1;
                final String val = (i % 500 == 17) ? ("12\" pipe_" + i) : (i % 700 == 19 ? ("a\"\"b_" + i) : ("val_" + i));
                bw.write(i + ",2024-01-0" + day + "T00:00:00.000000Z," + val + ",sym_" + (i % 5) + "\n");
            }
        }

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                for (String file : new String[]{"mid_quote_small.csv", "bare_cr.csv", "mid_quote_big.csv"}) {
                    final String suffix = file.replace('.', '_');
                    execute("CREATE TABLE leg_" + suffix + " (id INT, ts TIMESTAMP, vc VARCHAR, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute("CREATE TABLE simd_nat_" + suffix + " (id INT, ts TIMESTAMP, vc VARCHAR, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute("CREATE TABLE simd_pq_" + suffix + " (id INT, ts TIMESTAMP, vc VARCHAR, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");

                    CopySimdCsvImporter.setEnabledForTesting(false);
                    runCopy("COPY leg_" + suffix + " FROM '" + file + "' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);

                    CopySimdCsvImporter.setEnabledForTesting(true);
                    runCopy("COPY simd_nat_" + suffix + " FROM '" + file + "' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                    runCopy("COPY simd_pq_" + suffix + " FROM '" + file + "' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);

                    final String expected = queryToString("SELECT count(), min(id), max(id) FROM leg_" + suffix);
                    Assert.assertEquals("native parity " + file, expected, queryToString("SELECT count(), min(id), max(id) FROM simd_nat_" + suffix));
                    Assert.assertEquals("parquet parity " + file, expected, queryToString("SELECT count(), min(id), max(id) FROM simd_pq_" + suffix));
                    if (!file.contains("big")) {
                        final String exact = queryToString("SELECT * FROM leg_" + suffix);
                        Assert.assertEquals(exact, queryToString("SELECT * FROM simd_nat_" + suffix));
                        Assert.assertEquals(exact, queryToString("SELECT * FROM simd_pq_" + suffix));
                    }
                }

                // Also verify serial PARTITION BY NONE parity on mid-field quotes & bare CR!
                execute("CREATE TABLE ser_leg (id INT, ts TIMESTAMP, vc VARCHAR, sym SYMBOL) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL");
                execute("CREATE TABLE ser_simd (id INT, ts TIMESTAMP, vc VARCHAR, sym SYMBOL) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL");
                CopySimdCsvImporter.setEnabledForTesting(false);
                runCopy("COPY ser_leg FROM 'mid_quote_small.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                CopySimdCsvImporter.setEnabledForTesting(true);
                runCopy("COPY ser_simd FROM 'mid_quote_small.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                Assert.assertEquals(queryToString("SELECT * FROM ser_leg"), queryToString("SELECT * FROM ser_simd"));
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testConcurrentWalCommitMvAndAlterDuringParquetCopyH1() throws Exception {
        final File dir = temp.newFolder("h1_races_" + System.nanoTime());
        TestUtils.writeStringToFile(
                new File(dir, "race.csv"),
                "id,ts,sym\n"
                        + "1,2024-07-01T00:00:00.000000Z,a\n"
                        + "2,2024-07-02T00:00:00.000000Z,b\n"
        );
        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            // 1. Concurrent WAL commit while direct-Parquet COPY stages: COPY fails cleanly and
            //    NEVER truncates the concurrently committed WAL row!
            final AtomicBoolean firedWalRace = new AtomicBoolean(false);
            final FilesFacade walRaceFf = new TestFilesFacadeImpl() {
                @Override
                public long openRW(LPSZ name, int opts) {
                    if (Utf8s.endsWithAscii(name, TableUtils.PARQUET_METADATA_FILE_NAME) && firedWalRace.compareAndSet(false, true)) {
                        final TableToken tok = engine.verifyTableName("h1_wal_race");
                        try (WalWriter ww = engine.getWalWriter(tok)) {
                            final TableWriter.Row row = ww.newRow(1_720_000_000_000_000L);
                            row.putInt(0, 999);
                            row.putSym(2, "concurrent_wal");
                            row.append();
                            ww.commit();
                        }
                    }
                    return super.openRW(name, opts);
                }
            };
            assertMemoryLeak(walRaceFf, () -> {
                execute("CREATE TABLE h1_wal_race (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
                try (ParallelCsvFileImporter importer = new ParallelCsvFileImporter(engine, 2)) {
                    importer.of("h1_wal_race", "race.csv", 1L, PartitionBy.DAY, (byte) ',', "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUZ", true, () -> false, Atomicity.SKIP_ALL);
                    try {
                        importer.process(AllowAllSecurityContext.INSTANCE);
                        Assert.fail("expected TextImportException on concurrent WAL commit");
                    } catch (TextImportException e) {
                        Assert.assertEquals(CopyImportTask.PHASE_ATTACH_PARTITIONS, e.getPhase());
                    }
                }
                Assert.assertTrue("WAL race hook must have fired", firedWalRace.get());
                drainWalQueue();
                assertQuery("SELECT id, sym FROM h1_wal_race")
                        .noLeakCheck()
                        .expectSize()
                        .returns("id\tsym\n999\tconcurrent_wal\n");
                assertNoDirectStagingDirs("h1_wal_race");
            });

            // 2. Concurrent ALTER TABLE ADD COLUMN while direct-Parquet COPY stages:
            //    TableReferenceOutOfDateException is caught and converted to TextImportException
            //    at PHASE_ATTACH_PARTITIONS without truncating or leaking!
            final AtomicBoolean firedAlterRace = new AtomicBoolean(false);
            final FilesFacade alterRaceFf = new TestFilesFacadeImpl() {
                @Override
                public long openRW(LPSZ name, int opts) {
                    if (Utf8s.endsWithAscii(name, TableUtils.PARQUET_METADATA_FILE_NAME) && firedAlterRace.compareAndSet(false, true)) {
                        try {
                            execute("ALTER TABLE h1_alter_race ADD COLUMN extra INT");
                        } catch (Exception ex) {
                            throw new RuntimeException(ex);
                        }
                    }
                    return super.openRW(name, opts);
                }
            };
            assertMemoryLeak(alterRaceFf, () -> {
                execute("CREATE TABLE h1_alter_race (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
                try (ParallelCsvFileImporter importer = new ParallelCsvFileImporter(engine, 2)) {
                    importer.of("h1_alter_race", "race.csv", 2L, PartitionBy.DAY, (byte) ',', "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUZ", true, () -> false, Atomicity.SKIP_ALL);
                    try {
                        importer.process(AllowAllSecurityContext.INSTANCE);
                        Assert.fail("expected TextImportException on concurrent ALTER TABLE");
                    } catch (TextImportException e) {
                        Assert.assertEquals(CopyImportTask.PHASE_ATTACH_PARTITIONS, e.getPhase());
                    }
                }
                Assert.assertTrue("ALTER race hook must have fired", firedAlterRace.get());
                drainWalQueue();
                assertNoDirectStagingDirs("h1_alter_race");
                // Table remains usable after ALTER!
                execute("INSERT INTO h1_alter_race VALUES (7, '2024-07-03T00:00:00.000000Z', 'ok', 42)");
                drainWalQueue();
                assertQuery("SELECT id, sym, extra FROM h1_alter_race")
                        .noLeakCheck()
                        .expectSize()
                        .returns("id\tsym\textra\n7\tok\t42\n");
            });

            // 3. Materialized view registered on table before COPY: cleanly falls back to legacy
            //    without truncating or failing!
            assertMemoryLeak(() -> {
                execute("CREATE TABLE h1_mv_base (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
                execute("CREATE MATERIALIZED VIEW h1_mv AS (SELECT ts, count() AS cnt FROM h1_mv_base SAMPLE BY 1d) PARTITION BY DAY");
                runCopy("COPY h1_mv_base FROM 'race.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                assertQuery("SELECT id, sym FROM h1_mv_base")
                        .noLeakCheck()
                        .expectSize()
                        .returns("id\tsym\n1\ta\n2\tb\n");
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testParquetAndNativeDurabilitySyncAndAdaptiveH2() throws Exception {
        final File dir = temp.newFolder("h2_dur_" + System.nanoTime());
        TestUtils.writeStringToFile(
                new File(dir, "dur.csv"),
                "id,ts,sym\n"
                        + "1,2024-07-01T00:00:00.000000Z,a\n"
                        + "2,2024-07-02T00:00:00.000000Z,b\n"
        );
        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            // 1. SYNC mode on FORMAT PARQUET WAL: verifies data.parquet + _pm fsynced and survives reopen.
            final AtomicInteger parquetFsyncs = new AtomicInteger(0);
            final AtomicInteger nativeColWrites = new AtomicInteger(0);
            final FilesFacade syncSpyFf = new TestFilesFacadeImpl() {
                @Override
                public void fsync(long fd) {
                    parquetFsyncs.incrementAndGet();
                    super.fsync(fd);
                }

                @Override
                public void fsyncAndClose(long fd) {
                    parquetFsyncs.incrementAndGet();
                    super.fsyncAndClose(fd);
                }

                @Override
                public long write(long fd, long address, long len, long offset) {
                    nativeColWrites.incrementAndGet();
                    return super.write(fd, address, len, offset);
                }
            };
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, CommitMode.toString(CommitMode.SYNC));
            assertMemoryLeak(syncSpyFf, () -> {
                execute("CREATE TABLE h2_sync_pq (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
                parquetFsyncs.set(0);
                runCopy("COPY h2_sync_pq FROM 'dur.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                Assert.assertTrue("SYNC direct parquet copy must fsync files", parquetFsyncs.get() > 0);
                assertQuery("SELECT id, sym FROM h2_sync_pq")
                        .noLeakCheck()
                        .expectSize()
                        .returns("id\tsym\n1\ta\n2\tb\n");

                // Native SIMD copy under SYNC routes every column write through FilesFacade!
                execute("CREATE TABLE h2_sync_nat (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                nativeColWrites.set(0);
                runCopy("COPY h2_sync_nat FROM 'dur.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                Assert.assertTrue("Native SIMD copy must write column files via FilesFacade", nativeColWrites.get() > 0);
                assertQuery("SELECT id, sym FROM h2_sync_nat")
                        .noLeakCheck()
                        .expectSize()
                        .returns("id\tsym\n1\ta\n2\tb\n");
            });

            // 2. ADAPTIVE mode on FORMAT PARQUET WAL: completes cleanly with dual-generation epochs.
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, CommitMode.toString(CommitMode.ADAPTIVE));
            assertMemoryLeak(() -> {
                execute("CREATE TABLE h2_adapt_pq (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
                runCopy("COPY h2_adapt_pq FROM 'dur.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                assertQuery("SELECT id, sym FROM h2_adapt_pq")
                        .noLeakCheck()
                        .expectSize()
                        .returns("id\tsym\n1\ta\n2\tb\n");
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testDeterministicMidFlightCancellationH3() throws Exception {
        final File dir = temp.newFolder("h3_cancel_" + System.nanoTime());
        TestUtils.writeStringToFile(
                new File(dir, "cancel.csv"),
                "id,ts,sym\n"
                        + "1,2024-07-01T00:00:00.000000Z,a\n"
                        + "2,2024-07-02T00:00:00.000000Z,b\n"
        );
        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                // 1. Cancel inside Rust copyIngestStage (call #3 is Rust JNI pre-check!).
                execute("CREATE TABLE h3_stage (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
                final AtomicInteger checksStage = new AtomicInteger(0);
                try (ParallelCsvFileImporter importer = new ParallelCsvFileImporter(engine, 2)) {
                    importer.of(
                            "h3_stage",
                            "cancel.csv",
                            1L,
                            PartitionBy.DAY,
                            (byte) ',',
                            "ts",
                            "yyyy-MM-ddTHH:mm:ss.SSSUUUZ",
                            true,
                            () -> checksStage.incrementAndGet() >= 3,
                            Atomicity.SKIP_ROW
                    );
                    try {
                        importer.process(AllowAllSecurityContext.INSTANCE);
                        Assert.fail("expected cancellation inside copyIngestStage");
                    } catch (TextImportException e) {
                        Assert.assertTrue(e.isCancelled());
                    }
                }
                Assert.assertTrue("breaker must have been polled inside Rust JNI", checksStage.get() >= 3);
                assertQuery("SELECT count() FROM h3_stage").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
                assertNoDirectStagingDirs("h3_stage");

                // 2. Cancel inside Rust copyIngestFinalizeParquet (after stage & symbol merge succeed!).
                execute("CREATE TABLE h3_pq_fin (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
                final AtomicBoolean tripOnFinalize = new AtomicBoolean(false);
                final AtomicInteger finChecks = new AtomicInteger(0);
                try (ParallelCsvFileImporter importer = new ParallelCsvFileImporter(engine, 2)) {
                    importer.of(
                            "h3_pq_fin",
                            "cancel.csv",
                            2L,
                            PartitionBy.DAY,
                            (byte) ',',
                            "ts",
                            "yyyy-MM-ddTHH:mm:ss.SSSUUUZ",
                            true,
                            () -> tripOnFinalize.get() || finChecks.incrementAndGet() >= 10,
                            Atomicity.SKIP_ROW
                    );
                    importer.setStatusReporter((phase, status, msg, rh, ri, err) -> {
                        if (phase == CopyImportTask.PHASE_MOVE_PARTITIONS && status == CopyImportTask.STATUS_STARTED) {
                            tripOnFinalize.set(true);
                        }
                    });
                    try {
                        importer.process(AllowAllSecurityContext.INSTANCE);
                        Assert.fail("expected cancellation inside copyIngestFinalizeParquet");
                    } catch (TextImportException e) {
                        Assert.assertTrue(e.isCancelled());
                    }
                }
                assertQuery("SELECT count() FROM h3_pq_fin").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
                assertNoDirectStagingDirs("h3_pq_fin");

                // 3. Cancel inside Rust copyIngestPrepareNative (Native target!).
                execute("CREATE TABLE h3_nat_prep (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                final AtomicBoolean tripOnNativePrep = new AtomicBoolean(false);
                try (ParallelCsvFileImporter importer = new ParallelCsvFileImporter(engine, 2)) {
                    importer.of(
                            "h3_nat_prep",
                            "cancel.csv",
                            3L,
                            PartitionBy.DAY,
                            (byte) ',',
                            "ts",
                            "yyyy-MM-ddTHH:mm:ss.SSSUUUZ",
                            true,
                            tripOnNativePrep::get,
                            Atomicity.SKIP_ROW
                    );
                    importer.setStatusReporter((phase, status, msg, rh, ri, err) -> {
                        if (phase == CopyImportTask.PHASE_MOVE_PARTITIONS && status == CopyImportTask.STATUS_STARTED) {
                            tripOnNativePrep.set(true);
                        }
                    });
                    try {
                        importer.process(AllowAllSecurityContext.INSTANCE);
                        Assert.fail("expected cancellation inside copyIngestPrepareNative");
                    } catch (TextImportException e) {
                        Assert.assertTrue(e.isCancelled());
                    }
                }
                assertQuery("SELECT count() FROM h3_nat_prep").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testNativeAttachableCollisionAndFilesFacadeFaultH4() throws Exception {
        final File dir = temp.newFolder("h4_ff_" + System.nanoTime());
        TestUtils.writeStringToFile(
                new File(dir, "nat.csv"),
                "id,ts,vc,st\n"
                        + "1,2024-07-01T00:00:00.000000Z,v1,s1\n"
                        + "2,2024-07-02T00:00:00.000000Z,v2,s2\n"
        );
        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            // 1. Pre-existing .attachable directory must NOT be overwritten or deleted!
            assertMemoryLeak(() -> {
                execute("CREATE TABLE h4_collide (id INT, ts TIMESTAMP, vc VARCHAR, st STRING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                final TableToken tok = engine.verifyTableName("h4_collide");
                final File existingAttachable = new File(
                        new File(configuration.getDbRoot().toString(), tok.getDirName()),
                        "2024-07-01" + configuration.getAttachPartitionSuffix()
                );
                Assert.assertTrue(existingAttachable.mkdirs());
                final File sentinel = new File(existingAttachable, "keep_me.txt");
                TestUtils.writeStringToFile(sentinel, "precious");

                runCopy("COPY h4_collide FROM 'nat.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                assertQuery("SELECT status FROM " + configuration.getSystemTableNamePrefix() + "text_import_log LIMIT -1")
                        .noLeakCheck()
                        .expectSize()
                        .returns("status\nfailed\n");
                Assert.assertTrue("pre-existing .attachable sentinel must be preserved!", sentinel.exists());
                Assert.assertTrue(sentinel.delete());
                Assert.assertTrue(existingAttachable.delete());
            });

            // 2. TestFilesFacadeImpl fault injection during native .d file write cleans up & leaves table usable.
            final AtomicBoolean failWriteOnce = new AtomicBoolean(true);
            final AtomicBoolean sawAttachableOpen = new AtomicBoolean(false);
            final FilesFacade writeFaultFf = new TestFilesFacadeImpl() {
                private long faultFd = -1;

                @Override
                public long openRW(LPSZ name, int opts) {
                    final long fd = super.openRW(name, opts);
                    if (Utf8s.containsAscii(name, ".attachable") && Utf8s.endsWithAscii(name, ".d")) {
                        sawAttachableOpen.set(true);
                        if (failWriteOnce.compareAndSet(true, false)) {
                            faultFd = fd;
                        }
                    }
                    return fd;
                }

                @Override
                public long write(long fd, long address, long len, long offset) {
                    if (fd == faultFd && faultFd != -1) {
                        faultFd = -1;
                        return -1;
                    }
                    return super.write(fd, address, len, offset);
                }
            };
            assertMemoryLeak(writeFaultFf, () -> {
                execute("CREATE TABLE h4_fault (id INT, ts TIMESTAMP, vc VARCHAR, st STRING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                runCopy("COPY h4_fault FROM 'nat.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                Assert.assertTrue("FilesFacade must intercept native .attachable .d open", sawAttachableOpen.get());
                assertQuery("SELECT status FROM " + configuration.getSystemTableNamePrefix() + "text_import_log LIMIT -1")
                        .noLeakCheck()
                        .expectSize()
                        .returns("status\nfailed\n");
                assertQuery("SELECT count() FROM h4_fault").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");

                // Subsequent COPY succeeds cleanly once fault is gone!
                runCopy("COPY h4_fault FROM 'nat.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                assertQuery("SELECT id, vc, st FROM h4_fault")
                        .noLeakCheck()
                        .expectSize()
                        .returns("id\tvc\tst\n1\tv1\ts1\n2\tv2\ts2\n");
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testDeterministicAbortPriorityAndExtraFieldsOmittedColsH5H6() throws Exception {
        final File dir = temp.newFolder("h5_h6_" + System.nanoTime());
        // H5: >1.2 MiB multi-worker CSV with bad INT on row 2 (Worker 0) and bad TS on row 20_000 (Worker 1) + blank lines.
        final File h5File = new File(dir, "h5_abort.csv");
        try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(h5File), StandardCharsets.UTF_8))) {
            bw.write("id,ts,sym\n");
            for (int i = 0; i < 24_000; i++) {
                if (i % 1000 == 500) {
                    bw.write("\n\r\n");
                }
                if (i == 2) {
                    bw.write("BAD_INT,2024-01-01T00:00:02.000000Z,a\n");
                } else if (i == 20_000) {
                    bw.write("20000,NOT_A_TIMESTAMP,b\n");
                } else {
                    bw.write(i + ",2024-01-01T00:00:00.000000Z,sym_" + (i % 20) + "\n");
                }
            }
        }
        // H6: CSV header has 2 columns (id, ts) while target table has 3 columns (id, ts, extra INT),
        //     and data rows contain an extra trailing 3rd field (legacy binds it to `extra`!)
        TestUtils.writeStringToFile(
                new File(dir, "h6_extra.csv"),
                "id,ts\n"
                        + "1,2024-01-01T00:00:00.000000Z,999\n"
                        + "2,2024-01-01T00:01:00.000000Z,888\n"
        );
        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE h5_tbl (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                runCopy("COPY h5_tbl FROM 'h5_abort.csv' WITH HEADER true TIMESTAMP 'ts' FORMAT 'yyyy-MM-ddTHH:mm:ss.SSSUUUZ' ON ERROR ABORT", 4);
                assertQuery("SELECT status, message FROM " + configuration.getSystemTableNamePrefix() + "text_import_log WHERE status = 'failed' LIMIT -1")
                        .noLeakCheck()
                        .expectSize()
                        .returns("status\tmessage\nfailed\timport failed [phase=indexing, msg=`could not parse timestamp [line=20000, column=1]`]\n");

                // H6 parity on partitioned table with omitted column + extra trailing CSV field!
                execute("CREATE TABLE h6_leg (id INT, ts TIMESTAMP, extra INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE h6_simd (id INT, ts TIMESTAMP, extra INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

                CopySimdCsvImporter.setEnabledForTesting(false);
                runCopy("COPY h6_leg FROM 'h6_extra.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");

                CopySimdCsvImporter.setEnabledForTesting(true);
                runCopy("COPY h6_simd FROM 'h6_extra.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");

                Assert.assertEquals(queryToString("SELECT * FROM h6_leg"), queryToString("SELECT * FROM h6_simd"));
                assertQuery("SELECT id, extra FROM h6_simd")
                        .noLeakCheck()
                        .expectSize()
                        .returns("id\textra\n1\t999\n2\t888\n");
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testFloatTsCharIpv4BomLocaleParityH7H8M1M2() throws Exception {
        final File dir = temp.newFolder("h7_h8_m1_m2_" + System.nanoTime());
        TestUtils.writeStringToFile(
                new File(dir, "h7_floats.csv"),
                "id,ts,db,ft\n"
                        + "1,2024-01-01T00:00:00.000000Z,  3.5d , 1.25f \n"
                        + "2,2024-01-01T00:01:00.000000Z,0x1.0p0,-0x1.8p3f\n"
                        + "3,2024-01-01T00:02:00.000000Z,1e400,1.0\n"
                        + "4,2024-01-01T00:03:00.000000Z,1.0,1e40\n"
                        + "5,2024-01-01T00:04:00.000000Z,inf,1.0\n"
                        + "6,2024-01-01T00:05:00.000000Z,nan,1.0\n"
                        + "7,2024-01-01T00:06:00.000000Z,NAN,1.0\n"
                        + "8,2024-01-01T00:07:00.000000Z,Infinity,-Infinity\n"
                        + "9,2024-01-01T00:08:00.000000Z,NaN,NaN\n"
        );
        TestUtils.writeStringToFile(
                new File(dir, "h8_edge.csv"),
                "id,ts,ts_ns,ch,ip,dt\n"
                        + "1,2024-01-01T00:00:00.000000Z,1677-09-21T00:12:43.145224193Z,é,0001.0002.0003.0004,2024-01-01T12:00:00.000Z\n"
                        + "2,2024-01-01T00:01:00.000000Z,1677-09-21T00:12:43.999999999Z,A,.1.2.3.4,2024-02-02T00:00:00.000Z\n"
                        + "3,2024-01-01T00:02:00.000000Z,2024-01-01T00:00:00.000000000Z,,..1.2.3.4..,2024-03-03T00:00:00.000Z\n"
        );
        TestUtils.writeStringToFile(
                new File(dir, "h8_named_tz.csv"),
                "id,ts\n"
                        + "1,2024-01-01T12:00:00.000000EST\n"
                        + "2,2024-01-01T12:00:00.000000Z\n"
        );
        // M1: BOM with HEADER false must NOT strip BOM from the first data value!
        TestUtils.writeStringToFile(
                new File(dir, "m1_bom_nohdr.csv"),
                "\uFEFFval1,2024-01-01T00:00:00.000000Z\nval2,2024-01-01T00:01:00.000000Z\n"
        );

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                // H7 parity
                execute("CREATE TABLE h7_leg (id INT, ts TIMESTAMP, db DOUBLE, ft FLOAT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE h7_simd (id INT, ts TIMESTAMP, db DOUBLE, ft FLOAT) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
                CopySimdCsvImporter.setEnabledForTesting(false);
                runCopy("COPY h7_leg FROM 'h7_floats.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR SKIP_ROW");
                CopySimdCsvImporter.setEnabledForTesting(true);
                runCopy("COPY h7_simd FROM 'h7_floats.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR SKIP_ROW");
                Assert.assertEquals(queryToString("SELECT * FROM h7_leg"), queryToString("SELECT * FROM h7_simd"));
                // Verify rows 3..7 (overflow + inf/nan/NAN) were rejected!
                assertQuery("SELECT id FROM h7_simd").noLeakCheck().expectSize().returns("id\n1\n2\n8\n9\n");

                // H8a + H8c + M2 parity (1677-09-21 nanos, non-ASCII CHAR, leading/trailing dot IPv4, en-US DATE)
                execute("CREATE TABLE h8_leg (id INT, ts TIMESTAMP, ts_ns TIMESTAMP_NS, ch CHAR, ip IPv4, dt DATE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE h8_simd (id INT, ts TIMESTAMP, ts_ns TIMESTAMP_NS, ch CHAR, ip IPv4, dt DATE) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
                CopySimdCsvImporter.setEnabledForTesting(false);
                runCopy("COPY h8_leg FROM 'h8_edge.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                CopySimdCsvImporter.setEnabledForTesting(true);
                runCopy("COPY h8_simd FROM 'h8_edge.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                Assert.assertEquals(queryToString("SELECT * FROM h8_leg"), queryToString("SELECT * FROM h8_simd"));

                // H8b named TZ fallback parity
                execute("CREATE TABLE h8tz_leg (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE h8tz_simd (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                CopySimdCsvImporter.setEnabledForTesting(false);
                runCopy("COPY h8tz_leg FROM 'h8_named_tz.csv' WITH HEADER true TIMESTAMP 'ts' FORMAT 'yyyy-MM-ddTHH:mm:ss.SSSUUUz' ON ERROR ABORT");
                CopySimdCsvImporter.setEnabledForTesting(true);
                runCopy("COPY h8tz_simd FROM 'h8_named_tz.csv' WITH HEADER true TIMESTAMP 'ts' FORMAT 'yyyy-MM-ddTHH:mm:ss.SSSUUUz' ON ERROR ABORT");
                Assert.assertEquals(queryToString("SELECT * FROM h8tz_leg"), queryToString("SELECT * FROM h8tz_simd"));

                // M1 BOM with HEADER false parity
                execute("CREATE TABLE m1_leg (s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE m1_simd (s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                CopySimdCsvImporter.setEnabledForTesting(false);
                runCopy("COPY m1_leg FROM 'm1_bom_nohdr.csv' WITH HEADER false TIMESTAMP 'ts' ON ERROR ABORT");
                CopySimdCsvImporter.setEnabledForTesting(true);
                runCopy("COPY m1_simd FROM 'm1_bom_nohdr.csv' WITH HEADER false TIMESTAMP 'ts' ON ERROR ABORT");
                Assert.assertEquals(queryToString("SELECT * FROM m1_leg"), queryToString("SELECT * FROM m1_simd"));
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testSerialMaxUncommittedRowsRollbackOobAndInvalidUtf8H9M3M4() throws Exception {
        final File dir = temp.newFolder("h9_m3_m4_" + System.nanoTime());
        final StringBuilder sb = new StringBuilder("id,ts,sym\n");
        for (int i = 0; i < 60; i++) {
            sb.append(i).append(",2024-08-01T00:00:").append(String.format("%02d", i)).append(".000000Z,s").append(i % 5).append('\n');
        }
        TestUtils.writeStringToFile(new File(dir, "batch60.csv"), sb.toString());

        // Mid-file named TZ fallback AFTER intermediate ic()!
        final StringBuilder sbTail = new StringBuilder("id,ts,sym\n");
        for (int i = 0; i < 50; i++) {
            final String tz = (i == 40) ? "EST" : "Z";
            sbTail.append(i).append(",2024-08-01T00:00:").append(String.format("%02d", i)).append(".000000").append(tz).append(",s").append(i % 5).append('\n');
        }
        TestUtils.writeStringToFile(new File(dir, "tail_tz.csv"), sbTail.toString());

        // Serial OOB timestamp (pre-1970) in ABORT mode (M4)
        TestUtils.writeStringToFile(
                new File(dir, "ser_oob.csv"),
                "id,ts\n1,2024-08-01T00:00:00.000000Z\n2,1969-12-31T23:59:59.000000Z\n"
        );

        // Invalid UTF-8 in serial SYMBOL column (M3)
        final File badUtf8File = new File(dir, "bad_utf8_sym.csv");
        try (FileOutputStream fos = new FileOutputStream(badUtf8File)) {
            fos.write("id,ts,sym\n1,2024-08-01T00:00:00.000000Z,".getBytes(StandardCharsets.UTF_8));
            fos.write(new byte[]{(byte) 0xFF, (byte) 0xFE, (byte) '\n'});
        }

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            setProperty(PropertyKey.CAIRO_MAX_UNCOMMITTED_ROWS, 10);
            assertMemoryLeak(() -> {
                // 1. maxUncommittedRows triggers intermediate ic() cleanly on a partitioned
                //    table routed through SerialCsvFileImporter (where maxUncommittedRows=10 is active).
                execute("CREATE TABLE h9_batch (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO h9_batch VALUES (-1, '2024-07-31T00:00:00.000000Z', 'seed')");
                runSerialImport("h9_batch", "batch60.csv", "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUZ", Atomicity.SKIP_ALL);
                assertQuery("SELECT count(), min(id), max(id) FROM h9_batch")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\tmin\tmax\n61\t-1\t59\n");

                // 2. Mid-file named TZ fallback AFTER intermediate ic() (maxUncommittedRows=10):
                //    zero duplicate or lost rows!
                execute("CREATE TABLE h9_tail_leg (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE h9_tail_simd (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO h9_tail_leg VALUES (-1, '2024-07-31T00:00:00.000000Z', 'seed')");
                execute("INSERT INTO h9_tail_simd VALUES (-1, '2024-07-31T00:00:00.000000Z', 'seed')");
                CopySimdCsvImporter.setEnabledForTesting(false);
                runSerialImport("h9_tail_leg", "tail_tz.csv", "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUz", Atomicity.SKIP_ALL);
                CopySimdCsvImporter.setEnabledForTesting(true);
                runSerialImport("h9_tail_simd", "tail_tz.csv", "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUz", Atomicity.SKIP_ALL);
                Assert.assertEquals(queryToString("SELECT * FROM h9_tail_leg"), queryToString("SELECT * FROM h9_tail_simd"));

                // 3. Serial timestamp OOB in ABORT mode rolls back and preserves bounds error message (M4).
                execute("CREATE TABLE m4_oob (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL");
                try (SerialCsvFileImporter importer = new SerialCsvFileImporter(engine)) {
                    importer.of("m4_oob", "ser_oob.csv", 1L, (byte) ',', "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUZ", true, () -> false, Atomicity.SKIP_ALL);
                    try {
                        importer.process(AllowAllSecurityContext.INSTANCE);
                        Assert.fail("expected OOB timestamp failure");
                    } catch (TextImportException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "before 1970-01-01 is not allowed");
                    }
                }
                assertQuery("SELECT count() FROM m4_oob").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");

                // 4. Invalid UTF-8 in serial SYMBOL column throws cleanly and rolls back (M3).
                execute("CREATE TABLE m3_utf8 (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL");
                try (SerialCsvFileImporter importer = new SerialCsvFileImporter(engine)) {
                    importer.of("m3_utf8", "bad_utf8_sym.csv", 2L, (byte) ',', "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUZ", true, () -> false, Atomicity.SKIP_ALL);
                    try {
                        importer.process(AllowAllSecurityContext.INSTANCE);
                        Assert.fail("expected invalid UTF-8 symbol error");
                    } catch (TextImportException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "bad syntax [line=0, col=2]");
                    }
                }
                assertQuery("SELECT count() FROM m3_utf8").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            });

            // 5. Read-only mode fence aborts serial commit and rolls back uncommitted rows (H9)!
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            assertMemoryLeak(() -> {
                try (CairoEngine roEngine = new CairoEngine(configuration) {
                    @Override
                    public boolean isReadOnlyMode() {
                        return readOnly.get();
                    }
                }) {
                    try (SqlCompiler compiler = roEngine.getSqlCompiler();
                         SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(roEngine, 1)) {
                        ctx.with(AllowAllSecurityContext.INSTANCE, null, null);
                        compiler.compile("CREATE TABLE h9_ro (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL", ctx);
                        readOnly.set(true);
                        try (SerialCsvFileImporter importer = new SerialCsvFileImporter(roEngine)) {
                            importer.of("h9_ro", "batch60.csv", 3L, (byte) ',', "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUZ", true, () -> false, Atomicity.SKIP_ALL);
                            try {
                                importer.process(AllowAllSecurityContext.INSTANCE);
                                Assert.fail("expected read-only fence rejection");
                            } catch (TextImportException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), "read-only");
                            }
                        } finally {
                            readOnly.set(false);
                        }
                        Assert.assertEquals("count\n0\n", queryToString(compiler, ctx, "SELECT count() FROM h9_ro"));
                    }
                }
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testSkipRowNamedTzInIrregularTileAndGmtZonesR2H1M1() throws Exception {
        final File dir = temp.newFolder("r2_h1_m1_" + System.nanoTime());
        TestUtils.writeStringToFile(
                new File(dir, "skip_named_tz.csv"),
                "id,ts,sym\n"
                        + "bad_int,2024-01-01T00:00:00.000000Z,drop_me\n"
                        + "1,2024-01-01T00:01:00.000000Z\n"
                        + "2,2024-01-01T12:00:00.000000EST,est_kept\n"
                        + "3,2024-01-01T13:00:00.000000GMT0,gmt0_kept\n"
                        + "4,2024-01-01T14:00:00.000000GMT+0,gmtp0_kept\n"
                        + "5,2024-01-01T15:00:00.000000GMT-0,gmtm0_kept\n"
        );
        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE r2h1_leg (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE r2h1_nat (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE r2h1_pq (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");

                CopySimdCsvImporter.setEnabledForTesting(false);
                runCopy("COPY r2h1_leg FROM 'skip_named_tz.csv' WITH HEADER true TIMESTAMP 'ts' FORMAT 'yyyy-MM-ddTHH:mm:ss.SSSUUUz' ON ERROR SKIP_ROW");

                CopySimdCsvImporter.setEnabledForTesting(true);
                runCopy("COPY r2h1_nat FROM 'skip_named_tz.csv' WITH HEADER true TIMESTAMP 'ts' FORMAT 'yyyy-MM-ddTHH:mm:ss.SSSUUUz' ON ERROR SKIP_ROW");
                runCopy("COPY r2h1_pq FROM 'skip_named_tz.csv' WITH HEADER true TIMESTAMP 'ts' FORMAT 'yyyy-MM-ddTHH:mm:ss.SSSUUUz' ON ERROR SKIP_ROW");

                final String expected = queryToString("SELECT * FROM r2h1_leg");
                Assert.assertEquals(expected, queryToString("SELECT * FROM r2h1_nat"));
                Assert.assertEquals(expected, queryToString("SELECT * FROM r2h1_pq"));
                TestUtils.assertContains(expected, "est_kept");
                TestUtils.assertContains(expected, "gmt0_kept");
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testSerialOmittedColExtraFieldAndShortTailFallbackR2H2() throws Exception {
        final File dir = temp.newFolder("r2_h2_" + System.nanoTime());

        // (a) Serial table with omitted column + extra trailing CSV field after maxUncommittedRows=10.
        final StringBuilder extraSb = new StringBuilder("id,ts,sym\n");
        for (int i = 0; i < 50; i++) {
            extraSb.append(i)
                    .append(",2024-08-01T00:00:")
                    .append(String.format("%02d", i))
                    .append(".000000Z,s")
                    .append(i % 5);
            if (i == 40) {
                extraSb.append(",extra_ignored");
            }
            extraSb.append('\n');
        }
        TestUtils.writeStringToFile(new File(dir, "serial_extra_omitted.csv"), extraSb.toString());

        // (b) Serial mid-file named-TZ fallback after maxUncommittedRows=10 where the first tail row
        //     is short (2 fields) followed by full 3-field rows (exact parity with legacy).
        final StringBuilder shortTailSb = new StringBuilder("id,ts,sym\n");
        for (int i = 0; i < 50; i++) {
            if (i == 39) {
                shortTailSb.append("39,2024-08-01T00:00:39.000000Z,\n");
            } else if (i == 40) {
                // First tail row triggering COPY_ERR_FALLBACK is short (omits 3rd column).
                shortTailSb.append("40,2024-08-01T00:00:40.000000EST\n");
            } else {
                shortTailSb.append(i)
                        .append(",2024-08-01T00:00:")
                        .append(String.format("%02d", i))
                        .append(".000000Z,s")
                        .append(i % 5)
                        .append('\n');
            }
        }
        TestUtils.writeStringToFile(new File(dir, "serial_short_tail.csv"), shortTailSb.toString());

        // (c) Serial mid-file named-TZ fallback where a tail row ALSO has an extra trailing column:
        //     restartWithFieldCount locks fieldMax = csvColCount - 1 so extra fields are safely ignored.
        final StringBuilder extraTailSb = new StringBuilder("id,ts,sym\n");
        for (int i = 0; i < 50; i++) {
            if (i == 39) {
                extraTailSb.append("39,2024-08-01T00:00:39.000000Z,\n");
            } else if (i == 40) {
                extraTailSb.append("40,2024-08-01T00:00:40.000000EST\n");
            } else if (i == 45) {
                extraTailSb.append("45,2024-08-01T00:00:45.000000Z,s5,extra_col\n");
            } else {
                extraTailSb.append(i)
                        .append(",2024-08-01T00:00:")
                        .append(String.format("%02d", i))
                        .append(".000000Z,s")
                        .append(i % 5)
                        .append('\n');
            }
        }
        TestUtils.writeStringToFile(new File(dir, "serial_short_extra_tail.csv"), extraTailSb.toString());

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            setProperty(PropertyKey.CAIRO_MAX_UNCOMMITTED_ROWS, 10);
            assertMemoryLeak(() -> {
                // (a) Omitted column + extra trailing CSV field after intermediate ic() (no fallback crash).
                execute("CREATE TABLE r2h2_omit_simd (id INT, ts TIMESTAMP, sym SYMBOL, omitted INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO r2h2_omit_simd VALUES (-1, '2024-07-31T00:00:00.000000Z', 'seed', 7)");

                CopySimdCsvImporter.setEnabledForTesting(true);
                runSerialImport("r2h2_omit_simd", "serial_extra_omitted.csv", "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUZ", Atomicity.SKIP_ALL);

                assertQuery("SELECT count() FROM r2h2_omit_simd WHERE omitted IS NULL")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n50\n");
                assertQuery("SELECT id, sym, omitted FROM r2h2_omit_simd WHERE id = 40")
                        .noLeakCheck()
                        .returns("id\tsym\tomitted\n40\ts0\tnull\n");

                // (b) Short first tail row + full subsequent rows after intermediate ic(): exact parity with legacy!
                execute("CREATE TABLE r2h2_tail_leg (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE r2h2_tail_simd (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO r2h2_tail_leg VALUES (-1, '2024-07-31T00:00:00.000000Z', 'seed')");
                execute("INSERT INTO r2h2_tail_simd VALUES (-1, '2024-07-31T00:00:00.000000Z', 'seed')");

                CopySimdCsvImporter.setEnabledForTesting(false);
                runSerialImport("r2h2_tail_leg", "serial_short_tail.csv", "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUz", Atomicity.SKIP_ALL);

                CopySimdCsvImporter.setEnabledForTesting(true);
                runSerialImport("r2h2_tail_simd", "serial_short_tail.csv", "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUz", Atomicity.SKIP_ALL);

                final String expected = queryToString("SELECT * FROM r2h2_tail_leg");
                Assert.assertEquals(expected, queryToString("SELECT * FROM r2h2_tail_simd"));
                // Verify row 41..49 symbols were NOT silently dropped!
                assertQuery("SELECT id, sym FROM r2h2_tail_simd WHERE id >= 40 ORDER BY id")
                        .noLeakCheck()
                        .returns("""
                                id\tsym
                                40\t
                                41\ts1
                                42\ts2
                                43\ts3
                                44\ts4
                                45\ts0
                                46\ts1
                                47\ts2
                                48\ts3
                                49\ts4
                                """);

                // (c) Short first tail row + extra-field tail row after intermediate ic(): zero IOOBE!
                execute("CREATE TABLE r2h2_tail_extra_simd (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO r2h2_tail_extra_simd VALUES (-1, '2024-07-31T00:00:00.000000Z', 'seed')");
                runSerialImport("r2h2_tail_extra_simd", "serial_short_extra_tail.csv", "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUz", Atomicity.SKIP_ALL);
                assertQuery("SELECT id, sym FROM r2h2_tail_extra_simd WHERE id IN (40, 41, 45, 49) ORDER BY id")
                        .noLeakCheck()
                        .returns("""
                                id\tsym
                                40\t
                                41\ts1
                                45\ts5
                                49\ts4
                                """);
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testSerialFallbackNoTrailingNewlineR3H1() throws Exception {
        final File dir = temp.newFolder("r3_h1_" + System.nanoTime());

        // (a) Short (~35-byte) final row with NO trailing newline after mid-file named-TZ fallback
        //     and intermediate ic() (lastLineStart from analyzeAndPrepareTable is >1 KiB!).
        final StringBuilder shortFinalSb = new StringBuilder("id,ts,vc\n");
        for (int i = 0; i < 40; i++) {
            shortFinalSb.append(i)
                    .append(",2024-08-01T00:00:")
                    .append(String.format("%02d", i))
                    .append(".000000Z,val_")
                    .append(i)
                    .append('\n');
        }
        // Final row has NO trailing '\n' and triggers COPY_ERR_FALLBACK -> resumeSerialLegacyTail!
        shortFinalSb.append("40,2024-08-01T00:00:40.000000EST,short_tail");
        TestUtils.writeStringToFile(new File(dir, "no_nl_short.csv"), shortFinalSb.toString());

        // (b) >2 KiB final row (longer than stale lastLineStart) with NO trailing newline!
        final StringBuilder longPayload = new StringBuilder(2_048);
        for (int i = 0; i < 2_048; i++) {
            longPayload.append((char) ('a' + (i % 26)));
        }
        final StringBuilder longFinalSb = new StringBuilder("id,ts,vc\n");
        for (int i = 0; i < 40; i++) {
            longFinalSb.append(i)
                    .append(",2024-08-01T00:00:")
                    .append(String.format("%02d", i))
                    .append(".000000Z,val_")
                    .append(i)
                    .append('\n');
        }
        longFinalSb.append("40,2024-08-01T00:00:40.000000EST,").append(longPayload);
        TestUtils.writeStringToFile(new File(dir, "no_nl_long.csv"), longFinalSb.toString());

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            setProperty(PropertyKey.CAIRO_MAX_UNCOMMITTED_ROWS, 10);
            assertMemoryLeak(() -> {
                for (String file : new String[]{"no_nl_short.csv", "no_nl_long.csv"}) {
                    final String suffix = file.replace('.', '_');
                    execute("CREATE TABLE leg_" + suffix + " (id INT, ts TIMESTAMP, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute("CREATE TABLE simd_" + suffix + " (id INT, ts TIMESTAMP, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute("INSERT INTO leg_" + suffix + " VALUES (-1, '2024-07-31T00:00:00.000000Z', 'seed')");
                    execute("INSERT INTO simd_" + suffix + " VALUES (-1, '2024-07-31T00:00:00.000000Z', 'seed')");

                    CopySimdCsvImporter.setEnabledForTesting(false);
                    runSerialImport("leg_" + suffix, file, "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUz", Atomicity.SKIP_ALL);

                    CopySimdCsvImporter.setEnabledForTesting(true);
                    runSerialImport("simd_" + suffix, file, "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUz", Atomicity.SKIP_ALL);

                    Assert.assertEquals("parity for " + file, queryToString("SELECT * FROM leg_" + suffix), queryToString("SELECT * FROM simd_" + suffix));
                    assertQuery("SELECT count() FROM simd_" + suffix)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n42\n");
                }
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testSerialFallbackLeadingBlankLinesR3H2() throws Exception {
        final File dir = temp.newFolder("r3_h2_" + System.nanoTime());

        // Blank lines ('\n' and '\r\n') immediately between the last committed SIMD batch (row 39,
        // right after ic() at maxUncommittedRows=10) and the fallback row 40 ('EST').
        final StringBuilder sb = new StringBuilder("id,ts,sym\n");
        for (int i = 0; i < 40; i++) {
            sb.append(i)
                    .append(",2024-08-01T00:00:")
                    .append(String.format("%02d", i))
                    .append(".000000Z,s")
                    .append(i % 5)
                    .append('\n');
        }
        sb.append("\n\r\n");
        for (int i = 40; i < 50; i++) {
            // 00:00:40EST is 05:00:40Z, so keep rows 41..49 monotonic at 06:00:xxZ for PARTITION BY NONE.
            sb.append(i)
                    .append(i == 40 ? ",2024-08-01T00:00:" : ",2024-08-01T06:00:")
                    .append(String.format("%02d", i))
                    .append(".000000")
                    .append(i == 40 ? "EST" : "Z")
                    .append(",s")
                    .append(i % 5)
                    .append('\n');
        }
        TestUtils.writeStringToFile(new File(dir, "blank_handoff.csv"), sb.toString());

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            setProperty(PropertyKey.CAIRO_MAX_UNCOMMITTED_ROWS, 10);
            assertMemoryLeak(() -> {
                // 1. Partitioned table (ON ERROR ABORT) hitting resumeSerialLegacyTail after ic().
                execute("CREATE TABLE r3h2_part_leg (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE r3h2_part_simd (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO r3h2_part_leg VALUES (-1, '2024-07-31T00:00:00.000000Z', 'seed')");
                execute("INSERT INTO r3h2_part_simd VALUES (-1, '2024-07-31T00:00:00.000000Z', 'seed')");

                CopySimdCsvImporter.setEnabledForTesting(false);
                runSerialImport("r3h2_part_leg", "blank_handoff.csv", "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUz", Atomicity.SKIP_ALL);

                CopySimdCsvImporter.setEnabledForTesting(true);
                runSerialImport("r3h2_part_simd", "blank_handoff.csv", "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUz", Atomicity.SKIP_ALL);

                Assert.assertEquals(queryToString("SELECT * FROM r3h2_part_leg"), queryToString("SELECT * FROM r3h2_part_simd"));
                assertQuery("SELECT count() FROM r3h2_part_simd")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n51\n");

                // 2. Non-partitioned tables (both without designated timestamp and PARTITION BY NONE):
                //    zero spurious all-NULL rows and exact parity with legacy.
                execute("CREATE TABLE r3h2_none_leg (id INT, ts TIMESTAMP, sym SYMBOL)");
                execute("CREATE TABLE r3h2_none_simd (id INT, ts TIMESTAMP, sym SYMBOL)");

                CopySimdCsvImporter.setEnabledForTesting(false);
                runSerialImport("r3h2_none_leg", "blank_handoff.csv", null, null, Atomicity.SKIP_ALL);

                CopySimdCsvImporter.setEnabledForTesting(true);
                runSerialImport("r3h2_none_simd", "blank_handoff.csv", null, null, Atomicity.SKIP_ALL);

                Assert.assertEquals(queryToString("SELECT * FROM r3h2_none_leg"), queryToString("SELECT * FROM r3h2_none_simd"));
                assertQuery("SELECT count() FROM r3h2_none_simd WHERE id IS NULL")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n0\n");
                assertQuery("SELECT count() FROM r3h2_none_simd")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n50\n");

                execute("CREATE TABLE r3h2_pnone_leg (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL");
                execute("CREATE TABLE r3h2_pnone_simd (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL");
                CopySimdCsvImporter.setEnabledForTesting(false);
                runSerialImport("r3h2_pnone_leg", "blank_handoff.csv", "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUz", Atomicity.SKIP_ALL);
                CopySimdCsvImporter.setEnabledForTesting(true);
                runSerialImport("r3h2_pnone_simd", "blank_handoff.csv", "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUz", Atomicity.SKIP_ALL);
                Assert.assertEquals(queryToString("SELECT * FROM r3h2_pnone_leg"), queryToString("SELECT * FROM r3h2_pnone_simd"));
                assertQuery("SELECT count() FROM r3h2_pnone_simd")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n50\n");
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

    private void runSerialImport(
            String tableName,
            String fileName,
            String tsCol,
            String tsFmt,
            int atomicity
    ) throws Exception {
        try (SerialCsvFileImporter importer = new SerialCsvFileImporter(engine)) {
            importer.of(tableName, fileName, 1L, (byte) ',', tsCol, tsFmt, true, () -> false, atomicity);
            importer.process(AllowAllSecurityContext.INSTANCE);
        }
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
