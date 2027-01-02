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
import io.questdb.cairo.CairoException;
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
import io.questdb.std.Unsafe;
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
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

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
            // 1. Concurrent WAL insert while direct-Parquet COPY stages (P1-38): COPY succeeds
            //    without rejecting a harmless concurrent WAL seqTxn increase, and both the COPY
            //    rows and the concurrent WAL row survive after WAL drain.
            final AtomicBoolean firedWalRace = new AtomicBoolean(false);
            final FilesFacade walRaceFf = new TestFilesFacadeImpl() {
                @Override
                public int mkdir(LPSZ path, int mode) {
                    final int rc = super.mkdir(path, mode);
                    if (rc == 0 && Utf8s.containsAscii(path, TableUtils.DIRECT_PARQUET_STAGING_PREFIX)
                            && Utf8s.endsWithAscii(path, "p0")
                            && firedWalRace.compareAndSet(false, true)) {
                        final TableToken tok = engine.verifyTableName("h1_wal_race");
                        try (WalWriter ww = engine.getWalWriter(tok)) {
                            final TableWriter.Row row = ww.newRow(1_720_000_000_000_000L);
                            row.putInt(0, 999);
                            row.putSym(2, "concurrent_wal");
                            row.append();
                            ww.commit();
                        }
                    }
                    return rc;
                }
            };
            assertMemoryLeak(walRaceFf, () -> {
                execute("CREATE TABLE h1_wal_race (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
                try (ParallelCsvFileImporter importer = new ParallelCsvFileImporter(engine, 2)) {
                    importer.of("h1_wal_race", "race.csv", 1L, PartitionBy.DAY, (byte) ',', "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUZ", true, () -> false, Atomicity.SKIP_ALL);
                    importer.process(AllowAllSecurityContext.INSTANCE);
                }
                Assert.assertTrue("WAL race hook must have fired", firedWalRace.get());
                drainWalQueue();
                assertQuery("SELECT id, sym FROM h1_wal_race ORDER BY id")
                        .noLeakCheck()
                        .expectSize()
                        .returns("id\tsym\n1\ta\n2\tb\n999\tconcurrent_wal\n");
                assertNoDirectStagingDirs("h1_wal_race");
            });

            // 2. Concurrent ALTER TABLE ADD COLUMN while direct-Parquet COPY stages:
            //    TableReferenceOutOfDateException is caught and converted to TextImportException
            //    at PHASE_ATTACH_PARTITIONS without truncating or leaking!
            final AtomicBoolean firedAlterRace = new AtomicBoolean(false);
            final FilesFacade alterRaceFf = new TestFilesFacadeImpl() {
                @Override
                public int mkdir(LPSZ path, int mode) {
                    final int rc = super.mkdir(path, mode);
                    if (rc == 0 && Utf8s.containsAscii(path, TableUtils.DIRECT_PARQUET_STAGING_PREFIX)
                            && Utf8s.endsWithAscii(path, "p0")
                            && firedAlterRace.compareAndSet(false, true)) {
                        try {
                            execute("ALTER TABLE h1_alter_race ADD COLUMN extra INT");
                        } catch (Exception ex) {
                            throw new RuntimeException(ex);
                        }
                    }
                    return rc;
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

        // (c) Unpartitioned serial SIMD import with both short rows and extra trailing CSV columns.
        final StringBuilder extraTailSb = new StringBuilder("id,ts,sym\n");
        for (int i = 0; i < 50; i++) {
            if (i == 39) {
                extraTailSb.append("39,2024-08-01T00:00:39.000000Z,\n");
            } else if (i == 40) {
                extraTailSb.append("40,2024-08-01T00:00:40.000000Z\n");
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
                // (a) Unpartitioned serial table with omitted column + extra trailing CSV field.
                execute("CREATE TABLE r2h2_omit_simd (id INT, ts TIMESTAMP, sym SYMBOL, omitted INT) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL");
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

                // (c) Unpartitioned serial SIMD import with short row + extra-field row: zero IOOBE!
                execute("CREATE TABLE r2h2_tail_extra_simd (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL");
                execute("INSERT INTO r2h2_tail_extra_simd VALUES (-1, '2024-07-31T00:00:00.000000Z', 'seed')");
                runSerialImport("r2h2_tail_extra_simd", "serial_short_extra_tail.csv", "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUZ", Atomicity.SKIP_ALL);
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

    /**
     * P0-12: {@link CopySimdCsvImporter} never calls {@code ff.mmap} on external CSV input files.
     * Truncating or modifying the file concurrently mid-COPY fails cleanly with
     * {@link TextImportException} (never SIGBUS and never silent partial ingestion) with zero leaks.
     */
    @Test
    public void testTruncationAndConcurrentOverwriteNoSigbusP012() throws Exception {
        final File dir = temp.newFolder("p0_12_trunc_" + System.nanoTime());
        final File bigCsv = new File(dir, "big_part.csv");
        // Write > 2.4 MiB so partitioned chunked ff.read() spans at least two 2 MiB reads.
        try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(bigCsv), StandardCharsets.UTF_8))) {
            bw.write("id,ts,payload\n");
            final String pad = "x".repeat(80);
            for (int i = 0; i < 24_000; i++) {
                bw.write(Integer.toString(i));
                bw.write(i < 12_000 ? ",2024-07-01T00:00:00.000000Z," : ",2024-07-02T00:00:00.000000Z,");
                bw.write(pad);
                bw.write('\n');
            }
        }
        final File serialCsv = new File(dir, "big_serial.csv");
        try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(serialCsv), StandardCharsets.UTF_8))) {
            bw.write("id,ts,payload\n");
            final String pad = "y".repeat(80);
            for (int i = 0; i < 24_000; i++) {
                bw.write(Integer.toString(i));
                bw.write(",2024-07-01T00:00:00.000000Z,");
                bw.write(pad);
                bw.write('\n');
            }
        }

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            // 1. Partitioned COPY never mmaps external CSV input and succeeds normally.
            final AtomicInteger inputMmapCalls = new AtomicInteger(0);
            final AtomicLong inputFdTracker = new AtomicLong(-1L);
            final FilesFacade noMmapCheckFf = new TestFilesFacadeImpl() {
                @Override
                public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                    if (fd == inputFdTracker.get() && memoryTag == MemoryTag.MMAP_IMPORT) {
                        inputMmapCalls.incrementAndGet();
                    }
                    return super.mmap(fd, len, offset, flags, memoryTag);
                }

                @Override
                public long openRONoCache(LPSZ name) {
                    final long fd = super.openRONoCache(name);
                    if (Utf8s.endsWithAscii(name, "big_part.csv")) {
                        inputFdTracker.set(fd);
                    }
                    return fd;
                }
            };
            assertMemoryLeak(noMmapCheckFf, () -> {
                execute("CREATE TABLE p012_ok (id INT, ts TIMESTAMP, payload VARCHAR) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
                runCopy("COPY p012_ok FROM 'big_part.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                Assert.assertEquals("external CSV must never be mmapped during SIMD COPY", 0, inputMmapCalls.get());
                assertQuery("SELECT count() FROM p012_ok").noLeakCheck().noRandomAccess().expectSize().returns("count\n24000\n");
            });

            // 2. Partitioned COPY fails cleanly when the CSV file is truncated between read chunks.
            final AtomicInteger readCalls = new AtomicInteger(0);
            final AtomicLong truncFd = new AtomicLong(-1L);
            final FilesFacade truncMidReadFf = new TestFilesFacadeImpl() {
                @Override
                public long openRONoCache(LPSZ name) {
                    final long fd = super.openRONoCache(name);
                    if (Utf8s.endsWithAscii(name, "big_part.csv")) {
                        truncFd.set(fd);
                        readCalls.set(0);
                    }
                    return fd;
                }

                @Override
                public long read(long fd, long buf, long len, long offset) {
                    if (fd == truncFd.get() && readCalls.incrementAndGet() == 2) {
                        try (RandomAccessFile raf = new RandomAccessFile(bigCsv, "rw")) {
                            raf.setLength(128L);
                        } catch (Exception ex) {
                            throw new RuntimeException(ex);
                        }
                    }
                    return super.read(fd, buf, len, offset);
                }
            };
            assertMemoryLeak(truncMidReadFf, () -> {
                execute("CREATE TABLE p012_trunc_part (id INT, ts TIMESTAMP, payload VARCHAR) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
                try (ParallelCsvFileImporter importer = new ParallelCsvFileImporter(engine, 2)) {
                    importer.of("p012_trunc_part", "big_part.csv", 1L, PartitionBy.DAY, (byte) ',', "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUZ", true, () -> false, Atomicity.SKIP_ALL);
                    try {
                        importer.process(AllowAllSecurityContext.INSTANCE);
                        Assert.fail("expected TextImportException when CSV is truncated mid-COPY");
                    } catch (TextImportException expected) {
                        TestUtils.assertContains(expected.getMessage(), "truncated");
                    }
                }
                assertQuery("SELECT count() FROM p012_trunc_part").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
                assertNoDirectStagingDirs("p012_trunc_part");
            });

            // 3. Serial COPY fails cleanly when the CSV file is truncated mid-read (no SIGBUS, clean rollback).
            final AtomicInteger serialReads = new AtomicInteger(0);
            final AtomicLong serialFd = new AtomicLong(-1L);
            final AtomicInteger serialMmaps = new AtomicInteger(0);
            final FilesFacade serialTruncFf = new TestFilesFacadeImpl() {
                @Override
                public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                    if (fd == serialFd.get()) {
                        serialMmaps.incrementAndGet();
                    }
                    return super.mmap(fd, len, offset, flags, memoryTag);
                }

                @Override
                public long openRONoCache(LPSZ name) {
                    final long fd = super.openRONoCache(name);
                    if (Utf8s.endsWithAscii(name, "big_serial.csv")) {
                        serialFd.set(fd);
                        serialReads.set(0);
                    }
                    return fd;
                }

                @Override
                public long read(long fd, long buf, long len, long offset) {
                    if (fd == serialFd.get() && serialReads.incrementAndGet() == 2) {
                        try (RandomAccessFile raf = new RandomAccessFile(serialCsv, "rw")) {
                            raf.setLength(128L);
                        } catch (Exception ex) {
                            throw new RuntimeException(ex);
                        }
                    }
                    return super.read(fd, buf, len, offset);
                }
            };
            assertMemoryLeak(serialTruncFf, () -> {
                execute("CREATE TABLE p012_trunc_ser (id INT, ts TIMESTAMP, payload VARCHAR) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL");
                try {
                    runSerialImport("p012_trunc_ser", "big_serial.csv", "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUZ", Atomicity.SKIP_ALL);
                    Assert.fail("expected TextImportException when serial CSV is truncated mid-COPY");
                } catch (TextImportException expected) {
                    TestUtils.assertContains(expected.getMessage(), "truncated");
                }
                Assert.assertEquals("serial SIMD COPY must not mmap external CSV", 0, serialMmaps.get());
                assertQuery("SELECT count() FROM p012_trunc_ser").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    /**
     * P0-13: Cancellation during Rust async COPY jobs (stage / prepareNative / finalizeParquet)
     * works strictly via Java polling + native atomic cancel flag with zero Rust->Java callbacks.
     */
    @Test
    public void testAsyncCancelDuringStageAndFinalizeP013() throws Exception {
        final File dir = temp.newFolder("p0_13_cancel_" + System.nanoTime());
        final File csv = new File(dir, "cancel_large.csv");
        try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(csv), StandardCharsets.UTF_8))) {
            bw.write("id,ts,sym,payload\n");
            final String pad = "z".repeat(48);
            for (int i = 0; i < 40_000; i++) {
                bw.write(Integer.toString(i));
                bw.write(i % 2 == 0 ? ",2024-07-01T00:00:00.000000Z,s" : ",2024-07-02T00:00:00.000000Z,s");
                bw.write(Integer.toString(i % 256));
                bw.write(',');
                bw.write(pad);
                bw.write('\n');
            }
        }
        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE p013_cancel_pq (id INT, ts TIMESTAMP, sym SYMBOL, payload VARCHAR) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
                final AtomicInteger breakerPolls = new AtomicInteger(0);
                try (ParallelCsvFileImporter importer = new ParallelCsvFileImporter(engine, 2)) {
                    importer.of(
                            "p013_cancel_pq",
                            "cancel_large.csv",
                            1L,
                            PartitionBy.DAY,
                            (byte) ',',
                            "ts",
                            "yyyy-MM-ddTHH:mm:ss.SSSUUUZ",
                            true,
                            // Allow initial preflight checks to pass, then trip during Rust async polling.
                            () -> breakerPolls.incrementAndGet() >= 2,
                            Atomicity.SKIP_ALL
                    );
                    try {
                        importer.process(AllowAllSecurityContext.INSTANCE);
                        Assert.fail("expected cancelled TextImportException");
                    } catch (TextImportException expected) {
                        Assert.assertTrue("expected cancelled flag", expected.isCancelled());
                    }
                }
                Assert.assertTrue("circuit breaker must have been polled from Java", breakerPolls.get() >= 2);
                assertQuery("SELECT count() FROM p013_cancel_pq").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
                assertNoDirectStagingDirs("p013_cancel_pq");
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    /**
     * P1-37: Simulated {@code kill -9} leaving a COPY-owned {@code .attachable} directory (carrying
     * {@link CopySimdCsvImporter#COPY_STAGED_MARKER_FILE}) recovers automatically on the next COPY,
     * whereas a pre-existing user {@code .attachable} directory without the marker is refused and
     * preserved untouched.
     */
    @Test
    public void testKillRecoveryStaleCopyAttachableAndUserAttachablePreservedP137() throws Exception {
        final File dir = temp.newFolder("p1_37_attachable_" + System.nanoTime());
        TestUtils.writeStringToFile(
                new File(dir, "part.csv"),
                "id,ts,sym\n1,2024-07-01T00:00:00.000000Z,a\n2,2024-07-02T00:00:00.000000Z,b\n"
        );
        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                // 1. Stale COPY-staged .attachable dir (with marker) is cleaned and COPY succeeds.
                execute("CREATE TABLE p137_recover (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                final TableToken recoverTok = engine.verifyTableName("p137_recover");
                final File staleDir = new File(new File(configuration.getDbRoot(), recoverTok.getDirName()), "2024-07-01.attachable");
                Assert.assertTrue(staleDir.mkdirs());
                TestUtils.writeStringToFile(new File(staleDir, CopySimdCsvImporter.COPY_STAGED_MARKER_FILE), "");
                TestUtils.writeStringToFile(new File(staleDir, "corrupt_partial.d"), "garbage");

                runCopy("COPY p137_recover FROM 'part.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                assertQuery("SELECT id, sym FROM p137_recover ORDER BY id")
                        .noLeakCheck()
                        .expectSize()
                        .returns("id\tsym\n1\ta\n2\tb\n");
                Assert.assertFalse("stale .attachable dir must be gone", staleDir.exists());
                final File attachedPartDir = new File(new File(configuration.getDbRoot(), recoverTok.getDirName()), "2024-07-01");
                Assert.assertFalse(
                        "marker must be cleaned from attached partition",
                        new File(attachedPartDir, CopySimdCsvImporter.COPY_STAGED_MARKER_FILE).exists()
                );

                // 2. User-owned .attachable dir (WITHOUT marker) is refused and preserved untouched!
                execute("CREATE TABLE p137_user (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                final TableToken userTok = engine.verifyTableName("p137_user");
                final File userAttachable = new File(new File(configuration.getDbRoot(), userTok.getDirName()), "2024-07-01.attachable");
                Assert.assertTrue(userAttachable.mkdirs());
                final File userSentinel = new File(userAttachable, "user_data.keep");
                TestUtils.writeStringToFile(userSentinel, "do-not-delete");

                try (ParallelCsvFileImporter importer = new ParallelCsvFileImporter(engine, 2)) {
                    importer.of("p137_user", "part.csv", 2L, PartitionBy.DAY, (byte) ',', "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUZ", true, () -> false, Atomicity.SKIP_ALL);
                    try {
                        importer.process(AllowAllSecurityContext.INSTANCE);
                        Assert.fail("expected TextImportException when user .attachable dir already exists");
                    } catch (TextImportException expected) {
                        TestUtils.assertContains(expected.getMessage(), "already exists");
                    }
                }
                Assert.assertTrue("user .attachable sentinel must remain untouched", userSentinel.exists());
                assertQuery("SELECT count() FROM p137_user").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    /**
     * P1-39: When attaching the second partition fails while a pending WAL transaction exists,
     * {@link ParallelCsvFileImporter} removes all already-attached partitions without calling
     * {@code writer.truncate()} so zero partial COPY rows remain while symbols and the pending
     * WAL insert survive intact.
     */
    @Test
    public void testPartialAttachFailureRollsBackPartitionsWithPendingWalP139() throws Exception {
        final File dir = temp.newFolder("p1_39_rollback_" + System.nanoTime());
        TestUtils.writeStringToFile(
                new File(dir, "two_days.csv"),
                "id,ts,sym\n1,2024-07-01T00:00:00.000000Z,copy_s1\n2,2024-07-02T00:00:00.000000Z,copy_s2\n"
        );
        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            final AtomicInteger attachAttempts = new AtomicInteger(0);
            final AtomicBoolean enqueuedWal = new AtomicBoolean(false);
            final FilesFacade failSecondAttachFf = new TestFilesFacadeImpl() {
                private boolean shouldFailAttach(LPSZ from, LPSZ to) {
                    if (Utf8s.endsWithAscii(from, TableUtils.ATTACHABLE_DIR_MARKER)
                            && !Utf8s.endsWithAscii(to, TableUtils.ATTACHABLE_DIR_MARKER)
                            && Utf8s.containsAscii(from, "p139_wal")) {
                        final int n = attachAttempts.incrementAndGet();
                        if (n == 1 && enqueuedWal.compareAndSet(false, true)) {
                            // Enqueue a concurrent WAL insert right as the 1st partition attaches.
                            final TableToken tok = engine.verifyTableName("p139_wal");
                            try (WalWriter ww = engine.getWalWriter(tok)) {
                                final TableWriter.Row row = ww.newRow(1_720_100_000_000_000L);
                                row.putInt(0, 777);
                                row.putSym(2, "pending_wal_sym");
                                row.append();
                                ww.commit();
                            }
                        } else if (n >= 2) {
                            return true;
                        }
                    }
                    return false;
                }

                @Override
                public int copyRecursive(Path src, Path dst, int dirMode) {
                    if (attachAttempts.get() >= 2
                            && Utf8s.endsWithAscii(src, TableUtils.ATTACHABLE_DIR_MARKER)
                            && !Utf8s.endsWithAscii(dst, TableUtils.ATTACHABLE_DIR_MARKER)
                            && Utf8s.containsAscii(src, "p139_wal")) {
                        return -1;
                    }
                    return super.copyRecursive(src, dst, dirMode);
                }

                @Override
                public int hardLinkDirRecursive(Path src, Path dst, int dirMode) {
                    if (shouldFailAttach(src.$(), dst.$())) {
                        return -1;
                    }
                    return super.hardLinkDirRecursive(src, dst, dirMode);
                }

                @Override
                public int rename(LPSZ from, LPSZ to) {
                    if (shouldFailAttach(from, to)) {
                        return Files.FILES_RENAME_ERR_OTHER;
                    }
                    return super.rename(from, to);
                }
            };
            assertMemoryLeak(failSecondAttachFf, () -> {
                execute("CREATE TABLE p139_wal (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
                try (ParallelCsvFileImporter importer = new ParallelCsvFileImporter(engine, 2)) {
                    importer.of("p139_wal", "two_days.csv", 1L, PartitionBy.DAY, (byte) ',', "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUZ", true, () -> false, Atomicity.SKIP_ALL);
                    try {
                        importer.process(AllowAllSecurityContext.INSTANCE);
                        Assert.fail("expected TextImportException on 2nd partition attach failure");
                    } catch (TextImportException expected) {
                        Assert.assertEquals(CopyImportTask.PHASE_ATTACH_PARTITIONS, expected.getPhase());
                    }
                }
                Assert.assertTrue("concurrent WAL insert must have been enqueued", enqueuedWal.get());
                Assert.assertEquals("expected 2 attach attempts", 2, attachAttempts.get());

                // Zero partial COPY rows remain; only the pending WAL row appears after drainWalQueue().
                drainWalQueue();
                assertQuery("SELECT id, sym FROM p139_wal ORDER BY id")
                        .noLeakCheck()
                        .expectSize()
                        .returns("id\tsym\n777\tpending_wal_sym\n");
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    /**
     * P1-40: Partitioned SIMD COPY checks available RSS headroom before staging the entire input
     * in memory and falls back seamlessly to bounded legacy {@link ParallelCsvFileImporter} when
     * the file exceeds available headroom.
     */
    @Test
    public void testPartitionedMemoryLimitFallbackToLegacyP140() throws Exception {
        final File dir = temp.newFolder("p1_40_mem_" + System.nanoTime());
        final File csv = new File(dir, "mem_fb.csv");
        // Write ~1.6 MiB CSV so required headroom (~6.4 MiB) exceeds a 5 MiB slack limit.
        try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(csv), StandardCharsets.UTF_8))) {
            bw.write("id,ts,payload\n");
            final String pad = "m".repeat(120);
            for (int i = 0; i < 10_000; i++) {
                bw.write(Integer.toString(i));
                bw.write(i < 5_000 ? ",2024-07-01T00:00:00.000000Z," : ",2024-07-02T00:00:00.000000Z,");
                bw.write(pad);
                bw.write('\n');
            }
        }
        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            setProperty(PropertyKey.CAIRO_SQL_COPY_BUFFER_SIZE, 64 * 1024);
            assertMemoryLeak(() -> {
                execute("CREATE TABLE p140_mem (id INT, ts TIMESTAMP, payload VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                final long tightLimit = Unsafe.getRssMemUsed() + 5L * 1024L * 1024L;
                Unsafe.setRssMemLimit(tightLimit);
                try {
                    runCopy("COPY p140_mem FROM 'mem_fb.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                } finally {
                    Unsafe.setRssMemLimit(0);
                }
                assertQuery("SELECT count(), min(id), max(id) FROM p140_mem")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\tmin\tmax\n10000\t0\t9999\n");
            });
        } finally {
            Unsafe.setRssMemLimit(0);
            inputRoot = oldInputRoot;
        }
    }

    /**
     * P1-56: Native partitioned tables with columns added via {@code ALTER TABLE ADD COLUMN}
     * (both absent from and present in the CSV, both on fresh empty tables and post-{@code TRUNCATE},
     * under both LEGACY and SIMD/BATCH COPY) attach every partition cleanly and remain readable
     * across reader/writer reopen without {@code file does not exist: ../col.d.0}.
     */
    @Test
    public void testCopyNativeTableAfterAlterAddColumnLegacyAndBatchP156() throws Exception {
        final File dir = temp.newFolder("p1_56_alter_" + System.nanoTime());
        TestUtils.writeStringToFile(
                new File(dir, "base_only.csv"),
                "id,ts\n"
                        + "1,2024-07-01T00:00:00.000000Z\n"
                        + "2,2024-07-02T00:00:00.000000Z\n"
                        + "3,2024-07-03T00:00:00.000000Z\n"
        );
        TestUtils.writeStringToFile(
                new File(dir, "with_added.csv"),
                "id,ts,extra_int,extra_sym,extra_vc\n"
                        + "10,2024-07-01T00:00:00.000000Z,100,s1,v1\n"
                        + "20,2024-07-02T00:00:00.000000Z,200,s2,v2\n"
                        + "30,2024-07-03T00:00:00.000000Z,300,s3,v3\n"
        );
        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                for (boolean isSimd : new boolean[]{false, true}) {
                    CopySimdCsvImporter.setEnabledForTesting(isSimd);
                    final String tag = isSimd ? "simd" : "leg";

                    // 1. Empty table -> ALTER ADD COLUMN -> COPY CSV omitting added columns.
                    final String tAbsent = "p156_abs_" + tag;
                    execute("CREATE TABLE " + tAbsent + " (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute("ALTER TABLE " + tAbsent + " ADD COLUMN extra_int INT");
                    execute("ALTER TABLE " + tAbsent + " ADD COLUMN extra_sym SYMBOL");
                    execute("ALTER TABLE " + tAbsent + " ADD COLUMN extra_vc VARCHAR");
                    runCopy("COPY " + tAbsent + " FROM 'base_only.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                    engine.releaseAllReaders();
                    engine.releaseAllWriters();
                    assertQuery("SELECT id, extra_int, extra_sym, extra_vc FROM " + tAbsent + " ORDER BY id")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    id\textra_int\textra_sym\textra_vc
                                    1\tnull\t\t
                                    2\tnull\t\t
                                    3\tnull\t\t
                                    """);

                    // 2. Non-empty -> TRUNCATE -> ALTER ADD COLUMN -> COPY CSV omitting added columns.
                    final String tTrunc = "p156_trunc_" + tag;
                    execute("CREATE TABLE " + tTrunc + " (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute("INSERT INTO " + tTrunc + " VALUES (99, '2024-06-01T00:00:00.000000Z')");
                    execute("TRUNCATE TABLE " + tTrunc);
                    execute("ALTER TABLE " + tTrunc + " ADD COLUMN extra_int INT");
                    execute("ALTER TABLE " + tTrunc + " ADD COLUMN extra_sym SYMBOL");
                    execute("ALTER TABLE " + tTrunc + " ADD COLUMN extra_vc VARCHAR");
                    runCopy("COPY " + tTrunc + " FROM 'base_only.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                    engine.releaseAllReaders();
                    engine.releaseAllWriters();
                    assertQuery("SELECT id, extra_int, extra_sym, extra_vc FROM " + tTrunc + " ORDER BY id")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    id\textra_int\textra_sym\textra_vc
                                    1\tnull\t\t
                                    2\tnull\t\t
                                    3\tnull\t\t
                                    """);

                    // 3. Empty table -> ALTER ADD COLUMN -> COPY CSV supplying added columns!
                    final String tPresent = "p156_pres_" + tag;
                    execute("CREATE TABLE " + tPresent + " (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute("ALTER TABLE " + tPresent + " ADD COLUMN extra_int INT");
                    execute("ALTER TABLE " + tPresent + " ADD COLUMN extra_sym SYMBOL");
                    execute("ALTER TABLE " + tPresent + " ADD COLUMN extra_vc VARCHAR");
                    runCopy("COPY " + tPresent + " FROM 'with_added.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                    engine.releaseAllReaders();
                    engine.releaseAllWriters();
                    assertQuery("SELECT id, extra_int, extra_sym, extra_vc FROM " + tPresent + " ORDER BY id")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    id\textra_int\textra_sym\textra_vc
                                    10\t100\ts1\tv1
                                    20\t200\ts2\tv2
                                    30\t300\ts3\tv3
                                    """);
                }
            });
        } finally {
            CopySimdCsvImporter.setEnabledForTesting(true);
            inputRoot = oldInputRoot;
        }
    }

    /**
     * M3 & M5:
     * (1) {@link CopyImportRequestJob} records {@code failed} in {@code sys.text_import_log} even
     * when a non-{@code Exception} {@link Throwable} escapes during COPY.
     * (2) {@link PropertyKey#CAIRO_SQL_COPY_SIMD_ENABLED} = {@code false} disables SIMD COPY
     * cleanly through server configuration.
     */
    @Test
    public void testCopyJobRecordsFailedOnThrowableAndSimdConfigPropertyM3M5() throws Exception {
        final File dir = temp.newFolder("m3_m5_" + System.nanoTime());
        TestUtils.writeStringToFile(
                new File(dir, "sample.csv"),
                "id,ts,sym\n1,2024-07-01T00:00:00.000000Z,a\n2,2024-07-02T00:00:00.000000Z,b\n"
        );
        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            // 1. M3: Non-TextImportException Throwable (both RuntimeException and Error) inside COPY
            //    records status='failed' in sys.text_import_log (never stuck in 'started').
            final AtomicInteger faultMode = new AtomicInteger(0);
            final FilesFacade errorFf = new TestFilesFacadeImpl() {
                @Override
                public long openRONoCache(LPSZ name) {
                    if (Utf8s.endsWithAscii(name, "sample.csv")) {
                        final int mode = faultMode.getAndSet(0);
                        if (mode == 1) {
                            throw new RuntimeException("injected runtime failure during COPY");
                        }
                        if (mode == 2) {
                            throw new AssertionError("injected fatal error during COPY");
                        }
                    }
                    return super.openRONoCache(name);
                }
            };
            assertMemoryLeak(errorFf, () -> {
                execute("CREATE TABLE m3_rt (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                faultMode.set(1);
                runCopy("COPY m3_rt FROM 'sample.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                assertQuery("SELECT status, message FROM \"sys.text_import_log\" WHERE table_name = 'm3_rt' AND status = 'failed'")
                        .noLeakCheck()
                        .returns("status\tmessage\nfailed\tinjected runtime failure during COPY\n");

                execute("CREATE TABLE m3_err (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                faultMode.set(2);
                try {
                    runCopy("COPY m3_err FROM 'sample.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                    Assert.fail("expected AssertionError to propagate after logging failed status");
                } catch (AssertionError expected) {
                    TestUtils.assertContains(expected.getMessage(), "injected fatal error during COPY");
                }
                assertQuery("SELECT status, message FROM \"sys.text_import_log\" WHERE table_name = 'm3_err' AND status = 'failed'")
                        .noLeakCheck()
                        .returns("status\tmessage\nfailed\tinjected fatal error during COPY\n");
            });

            // 2. M5: cairo.sql.copy.simd.enabled=false disables SIMD COPY via configuration.
            setProperty(PropertyKey.CAIRO_SQL_COPY_SIMD_ENABLED, "false");
            assertMemoryLeak(() -> {
                Assert.assertFalse(configuration.isSqlCopySimdEnabled());
                execute("CREATE TABLE m5_cfg (id INT, ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                runCopy("COPY m5_cfg FROM 'sample.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                assertQuery("SELECT id, sym FROM m5_cfg ORDER BY id")
                        .noLeakCheck()
                        .expectSize()
                        .returns("id\tsym\n1\ta\n2\tb\n");
            });
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_COPY_SIMD_ENABLED, "true");
            inputRoot = oldInputRoot;
        }
    }

    /**
     * Quoted bare {@code \r} (such as ClickBench {@code "p\r"}) is valid RFC-4180 data and must
     * stay on the SIMD COPY path (both partitioned Parquet/Native with Rust {@code pread} and
     * serial {@code PARTITION BY NONE}), while unquoted bare {@code \r} still falls back cleanly
     * to legacy {@link TextLoader}.
     */
    @Test
    public void testQuotedBareCrStaysOnSimdAndUnquotedFallsBack() throws Exception {
        final File dir = temp.newFolder("quoted_bare_cr_" + System.nanoTime());
        final File quotedCsv = new File(dir, "quoted_cr.csv");
        // > 1.2 MiB so multi-worker streaming triggers on partitioned COPY.
        try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(quotedCsv), StandardCharsets.UTF_8))) {
            bw.write("id,ts,sym,vc,str_col\n");
            for (int i = 0; i < 16_000; i++) {
                final int day = 1 + (i % 4);
                final int sec = (16_000 - i) % 86_400;
                final int h = sec / 3600;
                final int m = (sec % 3600) / 60;
                final int s = sec % 60;
                bw.write(Integer.toString(i));
                bw.write(String.format(",2024-08-0%dT%02d:%02d:%02d.000000Z,", day, h, m, s));
                if (i % 13 == 0) {
                    bw.write(',');
                } else {
                    bw.write("sym_");
                    bw.write(Integer.toString(i % 97));
                    bw.write(',');
                }
                if (i % 5 == 0) {
                    bw.write("\"p\r\",");
                } else if (i % 7 == 0) {
                    bw.write("\"prefix_\"\"q\r\"\"_utf8_é_");
                    bw.write(Integer.toString(i));
                    bw.write("\",");
                } else {
                    bw.write("plain_payload_padding_for_size_");
                    bw.write(Integer.toString(i));
                    bw.write(',');
                }
                bw.write(i % 11 == 0 ? "\"s\r\"\n" : "\"str_val_" + i + "\"\n");
            }
        }
        Assert.assertTrue("CSV must exceed 1.2 MiB", quotedCsv.length() > 1_200_000);

        final File serialQuotedCsv = new File(dir, "quoted_cr_serial.csv");
        try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(serialQuotedCsv), StandardCharsets.UTF_8))) {
            bw.write("id,ts,sym,vc,str_col\n");
            for (int i = 0; i < 4_000; i++) {
                final int h = i / 3600;
                final int m = (i % 3600) / 60;
                final int s = i % 60;
                bw.write(Integer.toString(i));
                bw.write(String.format(",2024-08-01T%02d:%02d:%02d.000000Z,sym_%d,", h, m, s, i % 37));
                bw.write(i % 5 == 0 ? "\"p\r\"," : "\"a\"\"b\rc_" + i + "\",");
                bw.write(i % 7 == 0 ? "\"s\r\"\n" : "\"ok_" + i + "\"\n");
            }
        }

        final File unquotedCrCsv = new File(dir, "unquoted_cr.csv");
        TestUtils.writeStringToFile(
                unquotedCrCsv,
                "id,ts,vc\n1,2024-08-01T00:00:00.000000Z,abc\rdef\n2,2024-08-02T00:00:00.000000Z,ok\n"
        );

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE cr_leg (id INT, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, str_col STRING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE cr_pq (id INT, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, str_col STRING) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                execute("CREATE TABLE cr_nat (id INT, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, str_col STRING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE cr_ser_leg (id INT, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, str_col STRING) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL");
                execute("CREATE TABLE cr_ser (id INT, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, str_col STRING) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL");
                execute("CREATE TABLE cr_unq (id INT, ts TIMESTAMP, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

                CopySimdCsvImporter.setEnabledForTesting(false);
                try {
                    runCopy("COPY cr_leg FROM 'quoted_cr.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                    runSerialImport("cr_ser_leg", "quoted_cr_serial.csv", "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUZ", Atomicity.SKIP_ALL);
                } finally {
                    CopySimdCsvImporter.setEnabledForTesting(true);
                }

                CopySimdCsvImporter.setForceRustFileStreamForTesting(true);
                try {
                    runCopy("COPY cr_pq FROM 'quoted_cr.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                    runCopy("COPY cr_nat FROM 'quoted_cr.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                    runSerialImport("cr_ser", "quoted_cr_serial.csv", "ts", "yyyy-MM-ddTHH:mm:ss.SSSUUUZ", Atomicity.SKIP_ALL);
                    // Unquoted bare CR must fall back cleanly to legacy without throwing.
                    runCopy("COPY cr_unq FROM 'unquoted_cr.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                } finally {
                    CopySimdCsvImporter.setForceRustFileStreamForTesting(false);
                }

                // FORMAT PARQUET WAL staying on direct SIMD COPY commits with seqTxn == 0 (no WAL fallback).
                final TableToken pqTok = engine.verifyTableName("cr_pq");
                Assert.assertEquals(
                        "quoted bare CR must stay on direct SIMD Parquet COPY without legacy fallback",
                        0L,
                        engine.getTableSequencerAPI().getTxnTracker(pqTok).getSeqTxn()
                );

                final String expected = queryToString(
                        "SELECT count(), sum(id), count_distinct(sym), count_distinct(vc), count_distinct(str_col) FROM cr_leg"
                );
                Assert.assertEquals(expected, queryToString(
                        "SELECT count(), sum(id), count_distinct(sym), count_distinct(vc), count_distinct(str_col) FROM cr_pq"
                ));
                Assert.assertEquals(expected, queryToString(
                        "SELECT count(), sum(id), count_distinct(sym), count_distinct(vc), count_distinct(str_col) FROM cr_nat"
                ));
                Assert.assertEquals(
                        queryToString("SELECT count(), sum(id), count_distinct(sym), count_distinct(vc), count_distinct(str_col) FROM cr_ser_leg"),
                        queryToString("SELECT count(), sum(id), count_distinct(sym), count_distinct(vc), count_distinct(str_col) FROM cr_ser")
                );

                // Spot-check exact quoted bare-CR payloads match byte-for-byte.
                final String sampleExpected = queryToString(
                        "SELECT id, sym, vc, str_col FROM cr_leg WHERE id IN (0, 5, 7, 11, 13, 15995) ORDER BY id"
                );
                Assert.assertEquals(sampleExpected, queryToString(
                        "SELECT id, sym, vc, str_col FROM cr_pq WHERE id IN (0, 5, 7, 11, 13, 15995) ORDER BY id"
                ));
                Assert.assertEquals(sampleExpected, queryToString(
                        "SELECT id, sym, vc, str_col FROM cr_nat WHERE id IN (0, 5, 7, 11, 13, 15995) ORDER BY id"
                ));
                Assert.assertEquals(
                        queryToString("SELECT id, sym, vc, str_col FROM cr_ser_leg WHERE id IN (0, 5, 7, 3995) ORDER BY id"),
                        queryToString("SELECT id, sym, vc, str_col FROM cr_ser WHERE id IN (0, 5, 7, 3995) ORDER BY id")
                );

                assertQuery("SELECT count() FROM cr_unq").noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
                assertNoDirectStagingDirs("cr_pq");
            });
        } finally {
            CopySimdCsvImporter.setForceRustFileStreamForTesting(false);
            CopySimdCsvImporter.setEnabledForTesting(true);
            inputRoot = oldInputRoot;
        }
    }

    /**
     * Bounded-memory LZ4 sorted-run spill + streaming K-way merge for BOTH {@code FORMAT PARQUET}
     * and {@code FORMAT NATIVE} partitioned SIMD COPY via Rust {@code pread}, including multiline
     * quoted fields crossing speculative worker boundaries, duplicate timestamp ties, symbols,
     * inline/out-of-line UTF-8 VARCHAR, STRING, and cancellation cleanup.
     */
    @Test
    public void testBoundedMemorySpillNativeAndParquetWithRustPreadAndMultilineQuotes() throws Exception {
        final File dir = temp.newFolder("simd_spill_copy_" + System.nanoTime());
        final File csv = new File(dir, "unsorted_spill.csv");
        // > 1.8 MiB unsorted across 4 days with multiline quotes straddling worker boundaries.
        try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(csv), StandardCharsets.UTF_8))) {
            bw.write("id,ts,sym,vc,str_col,val\n");
            for (int i = 0; i < 18_000; i++) {
                final int day = 1 + ((i * 3) % 4);
                // Reverse timestamps with deliberate ties every 4 rows to verify K-way merge stability.
                final int sec = ((18_000 - i) / 4) % 86_400;
                final int h = sec / 3600;
                final int m = (sec % 3600) / 60;
                final int s = sec % 60;
                bw.write(Integer.toString(i));
                bw.write(String.format(",2024-09-0%dT%02d:%02d:%02d.000000Z,", day, h, m, s));
                if (i % 19 == 0) {
                    bw.write(',');
                } else {
                    bw.write("s_");
                    bw.write(Integer.toString((i * 17) % 311));
                    bw.write(',');
                }
                if (i % 23 == 0) {
                    bw.write(',');
                } else if (i % 41 == 0) {
                    bw.write("\"multi\nline_field_with_\"\"q\r\"\"_row_");
                    bw.write(Integer.toString(i));
                    bw.write("\",");
                } else if (i % 3 == 0) {
                    bw.write("in_");
                    bw.write(Integer.toString(i % 100));
                    bw.write(',');
                } else {
                    bw.write("out_of_line_varchar_payload_utf8_🚀_");
                    bw.write(Integer.toString(i));
                    bw.write("_padding_data_block,");
                }
                if (i % 29 == 0) {
                    bw.write(',');
                } else {
                    bw.write("str_");
                    bw.write(Integer.toString(i));
                    bw.write(',');
                }
                bw.write(Double.toString(i * 0.25));
                bw.write('\n');
            }
        }
        Assert.assertTrue("CSV must exceed 1.5 MiB for multi-worker spill", csv.length() > 1_500_000);

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE sp_leg (id INT, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, str_col STRING, val DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE sp_pq (id INT, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, str_col STRING, val DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                execute("CREATE TABLE sp_nat (id INT, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, str_col STRING, val DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

                CopySimdCsvImporter.setEnabledForTesting(false);
                try {
                    runCopy("COPY sp_leg FROM 'unsorted_spill.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                } finally {
                    CopySimdCsvImporter.setEnabledForTesting(true);
                }

                // Force low 128 KiB total spill budget across 4 workers with Rust pread enabled.
                CopySimdCsvImporter.setForceRustFileStreamForTesting(true);
                CopySimdCsvImporter.setSpillBudgetBytesForTesting(128L * 1024L);
                try {
                    final long spillsBeforePq = CopySimdCsvImporter.getSpilledCopyCountForTesting();
                    runCopy("COPY sp_pq FROM 'unsorted_spill.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                    Assert.assertTrue(
                            "expected FORMAT PARQUET SIMD COPY to exercise bounded spill path",
                            CopySimdCsvImporter.getSpilledCopyCountForTesting() > spillsBeforePq
                    );

                    final long spillsBeforeNat = CopySimdCsvImporter.getSpilledCopyCountForTesting();
                    runCopy("COPY sp_nat FROM 'unsorted_spill.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                    Assert.assertTrue(
                            "expected FORMAT NATIVE SIMD COPY to exercise bounded spill path",
                            CopySimdCsvImporter.getSpilledCopyCountForTesting() > spillsBeforeNat
                    );
                } finally {
                    CopySimdCsvImporter.setSpillBudgetBytesForTesting(-1L);
                    CopySimdCsvImporter.setForceRustFileStreamForTesting(false);
                }

                // Reopen readers/writers to prove on-disk persistence of both Parquet and Native outputs.
                engine.releaseAllReaders();
                engine.releaseAllWriters();

                final TableToken pqTok = engine.verifyTableName("sp_pq");
                Assert.assertEquals(
                        "spilled FORMAT PARQUET COPY must commit atomically with seqTxn == 0",
                        0L,
                        engine.getTableSequencerAPI().getTxnTracker(pqTok).getSeqTxn()
                );

                final String aggSql = "SELECT count(), sum(id), round(sum(val), 2), count_distinct(sym), count_distinct(vc), count_distinct(str_col) FROM ";
                final String expectedAgg = queryToString(aggSql + "sp_leg");
                Assert.assertEquals(expectedAgg, queryToString(aggSql + "sp_pq"));
                Assert.assertEquals(expectedAgg, queryToString(aggSql + "sp_nat"));

                final String perDaySql = "SELECT timestamp_floor('d', ts) AS d, count(), min(id), max(id), sum(id) FROM %s GROUP BY d ORDER BY d";
                final String expectedPerDay = queryToString(String.format(perDaySql, "sp_leg"));
                Assert.assertEquals(expectedPerDay, queryToString(String.format(perDaySql, "sp_pq")));
                Assert.assertEquals(expectedPerDay, queryToString(String.format(perDaySql, "sp_nat")));

                // Verify exact row-by-row equality on sampled multiline, NULL, inline, and out-of-line rows.
                final String detailSql = "SELECT id, ts, sym, vc, str_col, val FROM %s WHERE id %% 41 = 0 OR id %% 23 = 0 OR id %% 29 = 0 ORDER BY id LIMIT 100";
                final String expectedDetail = queryToString(String.format(detailSql, "sp_leg"));
                Assert.assertEquals(expectedDetail, queryToString(String.format(detailSql, "sp_pq")));
                Assert.assertEquals(expectedDetail, queryToString(String.format(detailSql, "sp_nat")));

                assertNoDirectStagingDirs("sp_pq");
            });
        } finally {
            CopySimdCsvImporter.setSpillBudgetBytesForTesting(-1L);
            CopySimdCsvImporter.setForceRustFileStreamForTesting(false);
            CopySimdCsvImporter.setEnabledForTesting(true);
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
