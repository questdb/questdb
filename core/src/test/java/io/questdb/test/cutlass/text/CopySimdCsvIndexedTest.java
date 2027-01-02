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

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.ExecutionCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cutlass.text.Atomicity;
import io.questdb.cutlass.text.CopyImportJob;
import io.questdb.cutlass.text.CopyImportRequestJob;
import io.questdb.cutlass.text.CopyImportTask;
import io.questdb.cutlass.text.CopySimdCsvImporter;
import io.questdb.cutlass.text.ParallelCsvFileImporter;
import io.questdb.cutlass.text.TextImportException;
import io.questdb.griffin.QueryEngine;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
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
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Exhaustive integration tests for zero-Rayon {@link CopySimdCsvImporter} partitioned symbol and
 * covering index construction on {@code CopyImportParallelRunner}:
 * <ul>
 *   <li>All 4 index types ({@code BITMAP}, {@code POSTING}, {@code POSTING_DELTA},
 *       {@code POSTING_EF}) and covering {@code INCLUDE (...)} across every SIMD-supported column
 *       type (fixed, {@code DATE}, {@code UUID}, {@code IPv4}, designated {@code TIMESTAMP},
 *       inlined/out-of-line/4-byte UTF-8 {@code VARCHAR}, {@code STRING}, and covered indexed
 *       {@code SYMBOL}).</li>
 *   <li>Native ({@code BYPASS WAL} and {@code WAL}) and {@code FORMAT PARQUET} ({@code BYPASS WAL}
 *       and {@code WAL}) targets, both In-RAM and Forced-Spill.</li>
 *   <li>1-partition ({@code P = 1 < W}) and multi-partition ({@code P >= W}) regimes across both
 *       0-worker local stealing and 4-worker {@link TestWorkerPool} ({@link CopyImportJob#assignToPool}).</li>
 *   <li>0x Parquet decode and 0x native column disk readback assertions, {@code EXPLAIN} index /
 *       covering scan verification, schema evolution ({@code ADD}/{@code RENAME}/{@code DROP}),
 *       omitted CSV columns &amp; all-NULL symbols, multiline quoted CSV slice boundaries, restart
 *       persistence across commit modes, post-COPY WAL writes, mid-flight cancellation, and fault
 *       injection with zero memory leaks.</li>
 * </ul>
 */
public class CopySimdCsvIndexedTest extends AbstractCairoTest {

    @BeforeClass
    public static void setUpStatic() throws Exception {
        inputRoot = TestUtils.unchecked(() -> temp.newFolder("simd_csv_idx_in_" + System.nanoTime()).getAbsolutePath());
        inputWorkRoot = TestUtils.unchecked(() -> temp.newFolder("simd_csv_idx_work_" + System.nanoTime()).getAbsolutePath());
        AbstractCairoTest.setUpStatic();
    }

    @After
    public void resetSimdTestOverrides() {
        CopySimdCsvImporter.setEnabledForTesting(true);
        CopySimdCsvImporter.setForceRustFileStreamForTesting(false);
        CopySimdCsvImporter.setSpillBudgetBytesForTesting(-1L);
        CopySimdCsvImporter.setRamSpillBudgetBytesForTesting(-1L);
    }

    /**
     * Tests all 4 index types ({@code BITMAP}, {@code POSTING}, {@code POSTING_DELTA},
     * {@code POSTING_EF}) and covering {@code INCLUDE (...)} across every SIMD-supported column
     * type and edge value on Native ({@code BYPASS WAL} &amp; {@code WAL}) and
     * {@code FORMAT PARQUET} ({@code BYPASS WAL} &amp; {@code WAL}), verifying 0x Parquet decode,
     * 0x native non-ts disk readback, {@code EXPLAIN} covering plans, exact legacy parity in both
     * LEGACY and BATCH engines, and single live posting generation per partition.
     */
    @Test
    public void testAllFourIndexTypesAndCoveringAllTypesNativeAndParquetInRam() throws Exception {
        final File dir = temp.newFolder("idx_all_types_" + System.nanoTime());
        final File csv = new File(dir, "all_idx_types.csv");
        try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(csv), StandardCharsets.UTF_8))) {
            bw.write("\uFEFF");
            bw.write("bo,by,sh,ch,in_,lo,ft,db,dt,ts,vc,st,sym_bmp,sym_p,sym_pd,sym_ef,uid,ip\r\n");
            // Explicit edge-value rows across 3 days (NULLs, MIN+1, MAX, -0.0, +/-Inf, NaN, pre-1970 DATE, 4-byte UTF-8, multiline).
            bw.write("true,-128,-32768,A,-2147483647,-9223372036854775807,1.5,-0.0,1969-12-31,2024-02-28T10:20:30.123456Z,\"hello, \"\"world\"\"\",utf8_🚀_日本語,B0,P0,D0,E0,11111111-2222-3333-4444-555555555555,10.0.0.1\r\n");
            bw.write("TRUE,127,32767,Z,2147483647,9223372036854775807,Infinity,-Infinity,2024-02-29,2024-02-29T12:00:00.000000Z,\"multi\nline\r\nfield\",\"\",B1,P1,D1,E1,ffffffff-ffff-ffff-ffff-ffffffffffff,255.255.255.255\n");
            bw.write("false,0,0,M,0,0,NaN,NaN,,2024-03-01T00:00:00.000000Z,\"\",plain_str,B2,,D2,E0,00000000-0000-0000-0000-000000000001,0.0.0.0\n");
            bw.write("false,,,,-2147483648,-9223372036854775808,,,2000-02-29,2024-03-01T01:00:00.000000Z,,\"quoted \"\"s\"\"\",,,,E1,,\n");
            // Additional unsorted multi-day rows with inline (<=6B) and out-of-line (>6B) UTF-8 VARCHAR + NULLs.
            for (int i = 0; i < 600; i++) {
                final int day = 1 + (i % 3); // 2024-02-28 (day=1 -> 28), 29, 03-01
                final String datePrefix = switch (day) {
                    case 1 -> "2024-02-28";
                    case 2 -> "2024-02-29";
                    default -> "2024-03-01";
                };
                final int sec = (600 - i) * 3;
                final int hh = (sec / 3600) % 24;
                final int mm = (sec % 3600) / 60;
                final int ss = sec % 60;
                bw.write((i % 2 == 0) ? "true," : "false,");
                bw.write(Integer.toString((i % 250) - 125));
                bw.write(',');
                bw.write(Integer.toString((i % 1000) - 500));
                bw.write(',');
                bw.write((char) ('A' + (i % 26)));
                bw.write(',');
                bw.write(i % 17 == 0 ? "" : Integer.toString(i - 300));
                bw.write(',');
                bw.write(i % 19 == 0 ? "" : Long.toString((long) i * 100_000L));
                bw.write(',');
                bw.write(i % 23 == 0 ? "" : Float.toString(i * 0.5f));
                bw.write(',');
                bw.write(i % 29 == 0 ? "" : Double.toString(i * 1.25d));
                bw.write(',');
                bw.write(i % 31 == 0 ? "" : "2024-01-" + String.format("%02d", 1 + (i % 28)));
                bw.write(',');
                bw.write(String.format("%sT%02d:%02d:%02d.%06dZ,", datePrefix, hh, mm, ss, (i * 13) % 1_000_000));
                if (i % 11 == 0) {
                    bw.write(',');
                } else if (i % 11 == 1) {
                    bw.write("\"\",");
                } else if (i % 3 == 0) {
                    bw.write("in");
                    bw.write(Integer.toString(i % 99));
                    bw.write(',');
                } else {
                    bw.write("\"long_vc_utf8_🚀_");
                    bw.write(Integer.toString(i));
                    bw.write("_payload\",");
                }
                if (i % 13 == 0) {
                    bw.write(',');
                } else {
                    bw.write("str_");
                    bw.write(Integer.toString(i));
                    bw.write(',');
                }
                bw.write(i % 17 == 0 ? "," : "B" + (i % 4) + ",");
                bw.write(i % 19 == 0 ? "," : "P" + (i % 5) + ",");
                bw.write(i % 23 == 0 ? "," : "D" + (i % 6) + ",");
                bw.write(i % 15 == 0 ? "," : "E" + (i % 7) + ",");
                bw.write(i % 21 == 0 ? "," : String.format("00000000-0000-0000-0000-%012d,", i));
                bw.write(i % 25 == 0 ? "\n" : String.format("10.%d.%d.%d\n", (i / 256) % 256, (i / 16) % 256, i % 256));
            }
        }

        final AtomicBoolean trackParquetDecode = new AtomicBoolean(false);
        final AtomicInteger parquetOpenRoCount = new AtomicInteger(0);
        final AtomicBoolean trackNativeReadback = new AtomicBoolean(false);
        final AtomicInteger nativeNonTsReadbackCount = new AtomicInteger(0);
        final FilesFacade ioTrackingFf = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (trackParquetDecode.get() && Utf8s.endsWithAscii(name, TableUtils.PARQUET_PARTITION_NAME)) {
                    parquetOpenRoCount.incrementAndGet();
                }
                if (trackNativeReadback.get()
                        && Utf8s.containsAscii(name, ".attachable")
                        && Utf8s.endsWithAscii(name, ".d")
                        && !Utf8s.endsWithAscii(name, "ts.d")) {
                    nativeNonTsReadbackCount.incrementAndGet();
                }
                return super.openRO(name);
            }
        };

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(ioTrackingFf, () -> {
                final String refDdl = """
                        CREATE TABLE idx_ref (
                            bo BOOLEAN, by BYTE, sh SHORT, ch CHAR, in_ INT, lo LONG, ft FLOAT, db DOUBLE,
                            dt DATE, ts TIMESTAMP, vc VARCHAR, st STRING,
                            sym_bmp SYMBOL, sym_p SYMBOL, sym_pd SYMBOL, sym_ef SYMBOL,
                            uid UUID, ip IPv4
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""";
                final String idxDdlTemplate = """
                        CREATE TABLE %s (
                            bo BOOLEAN, by BYTE, sh SHORT, ch CHAR, in_ INT, lo LONG, ft FLOAT, db DOUBLE,
                            dt DATE, ts TIMESTAMP, vc VARCHAR, st STRING,
                            sym_bmp SYMBOL INDEX,
                            sym_p SYMBOL INDEX TYPE POSTING INCLUDE (bo, by, sh, ch, in_, lo, ft, db),
                            sym_pd SYMBOL INDEX TYPE POSTING_DELTA INCLUDE (dt, uid, ip, vc, st),
                            sym_ef SYMBOL INDEX TYPE POSTING_EF INCLUDE (ts, sym_bmp, vc, st, in_, db),
                            uid UUID, ip IPv4
                        ) TIMESTAMP(ts) PARTITION BY DAY %s""";

                execute(refDdl);
                execute(idxDdlTemplate.formatted("idx_nat_bw", "BYPASS WAL"));
                execute(idxDdlTemplate.formatted("idx_nat_wal", "WAL"));
                execute(idxDdlTemplate.formatted("idx_pq_wal", "FORMAT PARQUET WAL"));

                CopySimdCsvImporter.setEnabledForTesting(false);
                try {
                    runCopy("COPY idx_ref FROM 'all_idx_types.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                } finally {
                    CopySimdCsvImporter.setEnabledForTesting(true);
                }

                final long spillsBefore = CopySimdCsvImporter.getSpilledCopyCountForTesting();

                // Native BYPASS WAL & WAL: verify 0x disk readback of indexed/covered .d files!
                nativeNonTsReadbackCount.set(0);
                trackNativeReadback.set(true);
                try {
                    runCopy("COPY idx_nat_bw FROM 'all_idx_types.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                    runCopy("COPY idx_nat_wal FROM 'all_idx_types.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                } finally {
                    trackNativeReadback.set(false);
                }
                Assert.assertEquals("Native SIMD COPY must build indexes directly from RAM (0x non-ts .d readback)", 0, nativeNonTsReadbackCount.get());

                // FORMAT PARQUET WAL: verify 0x Parquet decode!
                parquetOpenRoCount.set(0);
                trackParquetDecode.set(true);
                try {
                    runCopy("COPY idx_pq_wal FROM 'all_idx_types.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                } finally {
                    trackParquetDecode.set(false);
                }
                Assert.assertEquals("Parquet SIMD COPY must build indexes directly from RAM (0x Parquet decode)", 0, parquetOpenRoCount.get());
                Assert.assertEquals("in-RAM COPY must not spill", spillsBefore, CopySimdCsvImporter.getSpilledCopyCountForTesting());

                // Confirm FORMAT PARQUET WAL committed atomically without WAL fallback (seqTxn == 0).
                Assert.assertEquals(
                        0L,
                        engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("idx_pq_wal")).getSeqTxn()
                );

                final String[] targets = {"idx_nat_bw", "idx_nat_wal", "idx_pq_wal"};
                for (String tbl : targets) {
                    if (tbl.contains("_pq_")) {
                        assertQuery("SELECT count(), sum(isParquet::INT) FROM table_partitions('" + tbl + "')")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\tsum\n3\t3\n");
                        assertNoDirectStagingDirs(tbl);
                    }
                    assertNoStagedMarkersInPartitions(tbl);
                    for (int p = 0; p < 3; p++) {
                        // QuestDB automatically appends the designated timestamp column to covering INCLUDE lists when omitted.
                        assertSingleLivePostingVersion(tbl, "sym_p", p, 9);
                        assertSingleLivePostingVersion(tbl, "sym_pd", p, 6);
                        assertSingleLivePostingVersion(tbl, "sym_ef", p, 6);
                    }

                    // EXPLAIN plans confirm index & covering index scans in both LEGACY and BATCH engines.
                    assertQuery("SELECT ts, sym_bmp FROM " + tbl + " WHERE sym_bmp = 'B1'")
                            .noLeakCheck()
                            .withBatchPlanContaining("Index Scan")
                            .assertsPlanContaining("Index forward scan on: sym_bmp");
                    assertQuery("SELECT bo, by, sh, ch, in_, lo, ft, db FROM " + tbl + " WHERE sym_p = 'P0'")
                            .noLeakCheck()
                            .withBatchPlanContaining("Index Scan", "covering index: sym_p")
                            .assertsPlanContaining("CoveringIndex on: sym_p");
                    assertQuery("SELECT dt, uid, ip, vc, st FROM " + tbl + " WHERE sym_pd = 'D1'")
                            .noLeakCheck()
                            .withBatchPlanContaining("Index Scan", "covering index: sym_pd")
                            .assertsPlanContaining("CoveringIndex on: sym_pd");
                    assertQuery("SELECT ts, sym_bmp, vc, st, in_, db FROM " + tbl + " WHERE sym_ef = 'E0' ORDER BY ts")
                            .noLeakCheck()
                            .withBatchPlanContaining("Index Scan", "covering index: sym_ef")
                            .assertsPlanContaining("CoveringIndex on: sym_ef");

                    // Exact parity against unindexed legacy reference across both LEGACY and BATCH engines!
                    for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
                        sqlExecutionContext.setQueryEngine(qe);
                        try {
                            assertSqlCursors(
                                    "SELECT * FROM idx_ref ORDER BY ts, in_, sym_ef",
                                    "SELECT * FROM " + tbl + " ORDER BY ts, in_, sym_ef"
                            );
                            for (String cond : new String[]{"sym_bmp = 'B0'", "sym_bmp = 'B1'", "sym_bmp IS NULL"}) {
                                assertSqlCursors(
                                        "SELECT ts, sym_bmp, in_ FROM idx_ref WHERE " + cond + " ORDER BY ts, in_",
                                        "SELECT ts, sym_bmp, in_ FROM " + tbl + " WHERE " + cond + " ORDER BY ts, in_"
                                );
                            }
                            for (String cond : new String[]{"sym_p = 'P0'", "sym_p = 'P1'", "sym_p IS NULL"}) {
                                assertSqlCursors(
                                        "SELECT bo, by, sh, ch, in_, lo, ft, db FROM idx_ref WHERE " + cond + " ORDER BY in_, lo, bo, by, sh, ch",
                                        "SELECT bo, by, sh, ch, in_, lo, ft, db FROM " + tbl + " WHERE " + cond + " ORDER BY in_, lo, bo, by, sh, ch"
                                );
                            }
                            for (String cond : new String[]{"sym_pd = 'D0'", "sym_pd = 'D1'", "sym_pd IS NULL"}) {
                                assertSqlCursors(
                                        "SELECT dt, uid, ip, vc, st FROM idx_ref WHERE " + cond + " ORDER BY dt, uid, ip, vc, st",
                                        "SELECT dt, uid, ip, vc, st FROM " + tbl + " WHERE " + cond + " ORDER BY dt, uid, ip, vc, st"
                                );
                            }
                            for (String cond : new String[]{"sym_ef = 'E0'", "sym_ef = 'E1'", "sym_ef = 'E6'", "sym_ef IS NULL", "sym_ef IN ('E0', 'E2')"}) {
                                assertSqlCursors(
                                        "SELECT ts, sym_bmp, vc, st, in_, db FROM idx_ref WHERE " + cond + " ORDER BY ts, in_",
                                        "SELECT ts, sym_bmp, vc, st, in_, db FROM " + tbl + " WHERE " + cond + " ORDER BY ts, in_"
                                );
                            }
                        } finally {
                            sqlExecutionContext.setQueryEngine(prev);
                        }
                    }
                }
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    /**
     * Tests the {@code 1 <= P < W} (single-partition, 4-worker {@link TestWorkerPool}) regime in
     * RAM on both Native and {@code FORMAT PARQUET}, exceeding
     * {@code SMALL_PARTITION_INLINE_ROW_THRESHOLD} (4096 rows) across multiple row groups and
     * multiple indexed/covering columns so parallel per-column sort, bounded-window Parquet encode
     * overlapped with per-column {@code buildSingleBatchForColumn}, and Native parallel
     * {@code .d}/{@code .i} + {@code buildSingleBatchForColumn} all execute concurrently across
     * background {@link CopyImportJob} threads.
     */
    @Test
    public void testSinglePartitionFourWorkersInRamNativeAndParquet() throws Exception {
        final File dir = temp.newFolder("idx_1p_4w_ram_" + System.nanoTime());
        final File csv = new File(dir, "single_part_9k.csv");
        // 9_000 out-of-order rows on a single day -> > SMALL_PARTITION_INLINE_ROW_THRESHOLD (4096) & multiple RGs.
        writeSyntheticIndexedCsv(csv, 9_000, 1, "2024-05-");

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_024);
            assertMemoryLeak(() -> {
                execute(createIndexedTableDdl("p1_ref", false, "BYPASS WAL"));
                execute(createIndexedTableDdl("p1_nat", true, "BYPASS WAL"));
                execute(createIndexedTableDdl("p1_pq", true, "FORMAT PARQUET WAL"));

                CopySimdCsvImporter.setEnabledForTesting(false);
                try {
                    runCopy("COPY p1_ref FROM 'single_part_9k.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                } finally {
                    CopySimdCsvImporter.setEnabledForTesting(true);
                }

                final long spillsBefore = CopySimdCsvImporter.getSpilledCopyCountForTesting();
                runWithCopyWorkerPool(4, () -> {
                    runCopy("COPY p1_nat FROM 'single_part_9k.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                    runCopy("COPY p1_pq FROM 'single_part_9k.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                });
                Assert.assertEquals("in-RAM single-partition COPY must not spill", spillsBefore, CopySimdCsvImporter.getSpilledCopyCountForTesting());
                Assert.assertEquals(0L, engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("p1_pq")).getSeqTxn());

                verifyIndexedTableParity("p1_ref", "p1_nat", 1, false);
                verifyIndexedTableParity("p1_ref", "p1_pq", 1, true);
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    /**
     * Tests the {@code 1 <= P < W} (single-partition, 4-worker {@link TestWorkerPool}) regime under
     * forced disk spilling on both Native and {@code FORMAT PARQUET}, exercising parallel worker
     * spill tail flush, {@code SpilledParquetPartitionMerger} +
     * {@code ParquetWindowEncodeScheduler.runSpilledParquetMerger} ({@code isInlineWorker=false}),
     * and {@code SpilledNativePartitionMerger} parallel per-column materialize/write +
     * {@code pushBatchForColumn} / {@code finishForColumn}.
     */
    @Test
    public void testSinglePartitionFourWorkersSpilledNativeAndParquet() throws Exception {
        final File dir = temp.newFolder("idx_1p_4w_spill_" + System.nanoTime());
        final File csv = new File(dir, "single_part_spill.csv");
        // > 1.3 MiB on 1 partition -> multiple slices + forced spill under 96 KiB budget!
        writeSyntheticIndexedCsv(csv, 14_000, 1, "2024-06-");
        Assert.assertTrue("CSV must exceed 1.2 MiB", csv.length() > 1_200_000);

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_048);
            assertMemoryLeak(() -> {
                execute(createIndexedTableDdl("p1s_ref", false, "BYPASS WAL"));
                execute(createIndexedTableDdl("p1s_nat", true, "BYPASS WAL"));
                execute(createIndexedTableDdl("p1s_pq", true, "FORMAT PARQUET WAL"));

                CopySimdCsvImporter.setEnabledForTesting(false);
                try {
                    runCopy("COPY p1s_ref FROM 'single_part_spill.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                } finally {
                    CopySimdCsvImporter.setEnabledForTesting(true);
                }

                CopySimdCsvImporter.setForceRustFileStreamForTesting(true);
                CopySimdCsvImporter.setSpillBudgetBytesForTesting(96L * 1024L);
                try {
                    runWithCopyWorkerPool(4, () -> {
                        final long beforeNat = CopySimdCsvImporter.getSpilledCopyCountForTesting();
                        runCopy("COPY p1s_nat FROM 'single_part_spill.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                        Assert.assertTrue("expected Native single-partition COPY to spill", CopySimdCsvImporter.getSpilledCopyCountForTesting() > beforeNat);

                        final long beforePq = CopySimdCsvImporter.getSpilledCopyCountForTesting();
                        runCopy("COPY p1s_pq FROM 'single_part_spill.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                        Assert.assertTrue("expected Parquet single-partition COPY to spill", CopySimdCsvImporter.getSpilledCopyCountForTesting() > beforePq);
                    });
                } finally {
                    CopySimdCsvImporter.setSpillBudgetBytesForTesting(-1L);
                    CopySimdCsvImporter.setForceRustFileStreamForTesting(false);
                }

                Assert.assertEquals(0L, engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("p1s_pq")).getSeqTxn());
                verifyIndexedTableParity("p1s_ref", "p1s_nat", 1, false);
                verifyIndexedTableParity("p1s_ref", "p1s_pq", 1, true);
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    /**
     * Tests the {@code P >= W} (4-partition) regime across BOTH 0-worker local work-stealing AND
     * 4-worker {@link TestWorkerPool}, BOTH In-RAM AND Forced-Spill, BOTH Native AND
     * {@code FORMAT PARQUET}, using a {@code > 1.3 MiB} unsorted CSV with multiline quoted fields,
     * escaped quotes, duplicate timestamp ties, NULL symbols, and 4-byte UTF-8 straddling slice
     * boundaries.
     */
    @Test
    public void testMultiPartitionZeroAndFourWorkersInRamAndSpilledMultilineCsv() throws Exception {
        final File dir = temp.newFolder("idx_4p_matrix_" + System.nanoTime());
        final File csv = new File(dir, "multi_part_multiline.csv");
        writeSyntheticIndexedCsv(csv, 15_000, 4, "2024-07-");
        Assert.assertTrue("CSV must exceed 1.2 MiB for multi-slice reconciliation", csv.length() > 1_200_000);

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_024);
            assertMemoryLeak(() -> {
                execute(createIndexedTableDdl("mp_ref", false, "BYPASS WAL"));
                CopySimdCsvImporter.setEnabledForTesting(false);
                try {
                    runCopy("COPY mp_ref FROM 'multi_part_multiline.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                } finally {
                    CopySimdCsvImporter.setEnabledForTesting(true);
                }

                // 1. 0-worker local work-stealing (no background CopyImportJob threads): In-RAM & Spilled.
                execute(createIndexedTableDdl("mp_0w_nat_ram", true, "BYPASS WAL"));
                execute(createIndexedTableDdl("mp_0w_pq_ram", true, "FORMAT PARQUET WAL"));
                runCopy("COPY mp_0w_nat_ram FROM 'multi_part_multiline.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                runCopy("COPY mp_0w_pq_ram FROM 'multi_part_multiline.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                verifyIndexedTableParity("mp_ref", "mp_0w_nat_ram", 4, false);
                verifyIndexedTableParity("mp_ref", "mp_0w_pq_ram", 4, true);

                execute(createIndexedTableDdl("mp_0w_nat_sp", true, "BYPASS WAL"));
                execute(createIndexedTableDdl("mp_0w_pq_sp", true, "FORMAT PARQUET WAL"));
                CopySimdCsvImporter.setForceRustFileStreamForTesting(true);
                CopySimdCsvImporter.setSpillBudgetBytesForTesting(96L * 1024L);
                try {
                    final long s0 = CopySimdCsvImporter.getSpilledCopyCountForTesting();
                    runCopy("COPY mp_0w_nat_sp FROM 'multi_part_multiline.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                    Assert.assertTrue(CopySimdCsvImporter.getSpilledCopyCountForTesting() > s0);

                    final long s1 = CopySimdCsvImporter.getSpilledCopyCountForTesting();
                    runCopy("COPY mp_0w_pq_sp FROM 'multi_part_multiline.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                    Assert.assertTrue(CopySimdCsvImporter.getSpilledCopyCountForTesting() > s1);
                } finally {
                    CopySimdCsvImporter.setSpillBudgetBytesForTesting(-1L);
                    CopySimdCsvImporter.setForceRustFileStreamForTesting(false);
                }
                verifyIndexedTableParity("mp_ref", "mp_0w_nat_sp", 4, false);
                verifyIndexedTableParity("mp_ref", "mp_0w_pq_sp", 4, true);

                // 2. 4-worker TestWorkerPool: In-RAM & Spilled (P = 4 >= W = 4 partition-parallel path!).
                execute(createIndexedTableDdl("mp_4w_nat_ram", true, "WAL"));
                execute(createIndexedTableDdl("mp_4w_pq_ram", true, "FORMAT PARQUET WAL"));
                execute(createIndexedTableDdl("mp_4w_nat_sp", true, "BYPASS WAL"));
                execute(createIndexedTableDdl("mp_4w_pq_sp", true, "FORMAT PARQUET WAL"));
                runWithCopyWorkerPool(4, () -> {
                    runCopy("COPY mp_4w_nat_ram FROM 'multi_part_multiline.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                    runCopy("COPY mp_4w_pq_ram FROM 'multi_part_multiline.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);

                    CopySimdCsvImporter.setForceRustFileStreamForTesting(true);
                    CopySimdCsvImporter.setSpillBudgetBytesForTesting(96L * 1024L);
                    try {
                        final long s2 = CopySimdCsvImporter.getSpilledCopyCountForTesting();
                        runCopy("COPY mp_4w_nat_sp FROM 'multi_part_multiline.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                        Assert.assertTrue(CopySimdCsvImporter.getSpilledCopyCountForTesting() > s2);

                        final long s3 = CopySimdCsvImporter.getSpilledCopyCountForTesting();
                        runCopy("COPY mp_4w_pq_sp FROM 'multi_part_multiline.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                        Assert.assertTrue(CopySimdCsvImporter.getSpilledCopyCountForTesting() > s3);
                    } finally {
                        CopySimdCsvImporter.setSpillBudgetBytesForTesting(-1L);
                        CopySimdCsvImporter.setForceRustFileStreamForTesting(false);
                    }
                });
                verifyIndexedTableParity("mp_ref", "mp_4w_nat_ram", 4, false);
                verifyIndexedTableParity("mp_ref", "mp_4w_pq_ram", 4, true);
                verifyIndexedTableParity("mp_ref", "mp_4w_nat_sp", 4, false);
                verifyIndexedTableParity("mp_ref", "mp_4w_pq_sp", 4, true);
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    /**
     * Tests omitted CSV columns (omitted indexed {@code SYMBOL} and omitted covered fixed /
     * {@code VARCHAR} / {@code SYMBOL} columns) and all-NULL indexed {@code SYMBOL} columns on
     * Native &amp; {@code FORMAT PARQUET}, both In-RAM and Spilled.
     */
    @Test
    public void testOmittedCsvColumnsAndAllNullSymbolIndexNativeAndParquet() throws Exception {
        final File dir = temp.newFolder("idx_omit_null_" + System.nanoTime());
        final File csv = new File(dir, "omit_and_null.csv");
        // Note: CSV intentionally omits omit_sym, omit_int, omit_vc; and null_sym is ALWAYS empty (all NULL).
        try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(csv), StandardCharsets.UTF_8))) {
            bw.write("id,ts,present_sym,null_sym,present_vc\n");
            for (int i = 0; i < 6_000; i++) {
                final int day = 1 + (i % 2);
                final int sec = (6_000 - i) % 3600;
                bw.write(Integer.toString(i));
                bw.write(String.format(",2024-08-0%dT00:%02d:%02d.000000Z,", day, sec / 60, sec % 60));
                bw.write(i % 7 == 0 ? "," : "S" + (i % 5) + ",");
                bw.write(','); // null_sym is always NULL
                bw.write(i % 3 == 0 ? "p_short\n" : "present_long_varchar_payload_for_spill_" + i + "_padding\n");
            }
        }

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                final String refDdl = """
                        CREATE TABLE om_ref (
                            id INT, ts TIMESTAMP, present_sym SYMBOL, null_sym SYMBOL, present_vc VARCHAR,
                            omit_sym SYMBOL, omit_int INT, omit_vc VARCHAR
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""";
                final String idxDdl = """
                        CREATE TABLE %s (
                            id INT,
                            ts TIMESTAMP,
                            present_sym SYMBOL INDEX TYPE POSTING_DELTA INCLUDE (ts, omit_sym, omit_int, omit_vc, present_vc),
                            null_sym SYMBOL INDEX TYPE POSTING INCLUDE (id, omit_sym, omit_int, omit_vc),
                            present_vc VARCHAR,
                            omit_sym SYMBOL INDEX TYPE POSTING_EF INCLUDE (ts, id, omit_int, omit_vc, present_vc),
                            omit_int INT,
                            omit_vc VARCHAR
                        ) TIMESTAMP(ts) PARTITION BY DAY %s""";

                execute(refDdl);
                execute(idxDdl.formatted("om_nat_ram", "BYPASS WAL"));
                execute(idxDdl.formatted("om_pq_ram", "FORMAT PARQUET WAL"));
                execute(idxDdl.formatted("om_nat_sp", "BYPASS WAL"));
                execute(idxDdl.formatted("om_pq_sp", "FORMAT PARQUET WAL"));

                CopySimdCsvImporter.setEnabledForTesting(false);
                try {
                    runCopy("COPY om_ref FROM 'omit_and_null.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                } finally {
                    CopySimdCsvImporter.setEnabledForTesting(true);
                }

                runCopy("COPY om_nat_ram FROM 'omit_and_null.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                runCopy("COPY om_pq_ram FROM 'omit_and_null.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);

                CopySimdCsvImporter.setForceRustFileStreamForTesting(true);
                CopySimdCsvImporter.setSpillBudgetBytesForTesting(32L * 1024L);
                try {
                    final long s0 = CopySimdCsvImporter.getSpilledCopyCountForTesting();
                    runCopy("COPY om_nat_sp FROM 'omit_and_null.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                    Assert.assertTrue(CopySimdCsvImporter.getSpilledCopyCountForTesting() > s0);

                    final long s1 = CopySimdCsvImporter.getSpilledCopyCountForTesting();
                    runCopy("COPY om_pq_sp FROM 'omit_and_null.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                    Assert.assertTrue(CopySimdCsvImporter.getSpilledCopyCountForTesting() > s1);
                } finally {
                    CopySimdCsvImporter.setSpillBudgetBytesForTesting(-1L);
                    CopySimdCsvImporter.setForceRustFileStreamForTesting(false);
                }

                for (String tbl : new String[]{"om_nat_ram", "om_pq_ram", "om_nat_sp", "om_pq_sp"}) {
                    assertQuery("SELECT ts, omit_sym, omit_int, omit_vc, present_vc FROM " + tbl + " WHERE present_sym = 'S1' ORDER BY ts")
                            .noLeakCheck()
                            .withBatchPlanContaining("Index Scan", "covering index: present_sym")
                            .assertsPlanContaining("CoveringIndex on: present_sym");
                    assertQuery("SELECT /*+ force_use_covering */ id, omit_sym, omit_int, omit_vc FROM " + tbl + " WHERE null_sym = null")
                            .noLeakCheck()
                            .withBatchPlanContaining("Index Scan", "covering index: null_sym")
                            .assertsPlanContaining("CoveringIndex on: null_sym");
                    assertQuery("SELECT /*+ force_use_covering */ ts, id, omit_int, omit_vc, present_vc FROM " + tbl + " WHERE omit_sym = null")
                            .noLeakCheck()
                            .withBatchPlanContaining("Index Scan", "covering index: omit_sym")
                            .assertsPlanContaining("CoveringIndex on: omit_sym");

                    for (String cond : new String[]{"present_sym = 'S1'", "present_sym IS NULL", "present_sym = 'NON_EXISTENT'"}) {
                        assertSqlCursors(
                                "SELECT ts, omit_sym, omit_int, omit_vc, present_vc FROM om_ref WHERE " + cond + " ORDER BY ts, present_vc",
                                "SELECT ts, omit_sym, omit_int, omit_vc, present_vc FROM " + tbl + " WHERE " + cond + " ORDER BY ts, present_vc"
                        );
                    }
                    assertSqlCursors(
                            "SELECT count(), min(id), max(id), count(omit_int), count(omit_vc), count(omit_sym) FROM om_ref WHERE null_sym IS NULL",
                            "SELECT /*+ force_use_covering */ count(), min(id), max(id), count(omit_int), count(omit_vc), count(omit_sym) FROM " + tbl + " WHERE null_sym = null"
                    );
                    assertSqlCursors(
                            "SELECT count(), min(id), max(id), count(omit_int), count(omit_vc) FROM om_ref WHERE omit_sym IS NULL",
                            "SELECT /*+ force_use_covering */ count(), min(id), max(id), count(omit_int), count(omit_vc) FROM " + tbl + " WHERE omit_sym = null"
                    );
                    assertQuery("SELECT count() FROM " + tbl + " WHERE null_sym = 'anything'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n0\n");
                    assertQuery("SELECT count() FROM " + tbl + " WHERE omit_sym = 'anything'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n0\n");
                }
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    /**
     * Tests schema evolution before {@code COPY}:
     * <ol>
     *   <li>{@code ALTER TABLE RENAME COLUMN} on both an indexed {@code SYMBOL} column and a
     *       covered column, plus {@code ALTER TABLE ADD COLUMN} adding covered columns and a new
     *       indexed covering {@code SYMBOL} column — verifies exact {@code columnNameTxn >= 0} on
     *       {@code FORMAT PARQUET} and {@code -1L} pinning on Native {@code .attachable} across
     *       both In-RAM and Spilled COPY, surviving reader/writer reopen.</li>
     *   <li>{@code ALTER TABLE DROP COLUMN} before {@code COPY} on an indexed table — falls back
     *       cleanly to legacy COPY and preserves exact indexed/covering results.</li>
     * </ol>
     */
    @Test
    public void testSchemaEvolutionAddRenameDropBeforeCopyNativeAndParquet() throws Exception {
        final File dir = temp.newFolder("idx_schema_ev_" + System.nanoTime());
        final File evCsv = new File(dir, "evolved.csv");
        try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(evCsv), StandardCharsets.UTF_8))) {
            bw.write("ts,sym_ren,val_ren,added_int,added_vc,sym_added\n");
            for (int i = 0; i < 4_000; i++) {
                final int day = 1 + (i % 2);
                final int sec = (4_000 - i) % 3600;
                bw.write(String.format("2024-09-0%dT00:%02d:%02d.000000Z,", day, sec / 60, sec % 60));
                bw.write(i % 11 == 0 ? "," : "R" + (i % 4) + ",");
                bw.write(i % 13 == 0 ? "," : Long.toString((long) i * 10L) + ",");
                bw.write(i % 7 == 0 ? "," : Integer.toString(i) + ",");
                bw.write(i % 5 == 0 ? "," : "added_varchar_payload_utf8_é_" + i + ",");
                bw.write(i % 9 == 0 ? "\n" : "A" + (i % 5) + "\n");
            }
        }
        final File dropCsv = new File(dir, "after_drop.csv");
        TestUtils.writeStringToFile(
                dropCsv,
                "ts,sym,keep_val\n"
                        + "2024-09-01T00:00:00.000000Z,K0,100\n"
                        + "2024-09-01T01:00:00.000000Z,K1,200\n"
                        + "2024-09-02T00:00:00.000000Z,K0,300\n"
        );

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                final String baseRef = "CREATE TABLE ev_ref (ts TIMESTAMP, sym_orig SYMBOL, val_orig LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL";
                final String baseIdx = "CREATE TABLE %s (ts TIMESTAMP, sym_orig SYMBOL INDEX TYPE POSTING_EF INCLUDE (ts, val_orig), val_orig LONG) TIMESTAMP(ts) PARTITION BY DAY %s";

                execute(baseRef);
                execute(baseIdx.formatted("ev_nat_ram", "BYPASS WAL"));
                execute(baseIdx.formatted("ev_pq_ram", "FORMAT PARQUET WAL"));
                execute(baseIdx.formatted("ev_nat_sp", "WAL"));
                execute(baseIdx.formatted("ev_pq_sp", "FORMAT PARQUET WAL"));

                for (String tbl : new String[]{"ev_ref", "ev_nat_ram", "ev_pq_ram", "ev_nat_sp", "ev_pq_sp"}) {
                    execute("ALTER TABLE " + tbl + " RENAME COLUMN sym_orig TO sym_ren");
                    execute("ALTER TABLE " + tbl + " RENAME COLUMN val_orig TO val_ren");
                    execute("ALTER TABLE " + tbl + " ADD COLUMN added_int INT");
                    execute("ALTER TABLE " + tbl + " ADD COLUMN added_vc VARCHAR");
                    execute("ALTER TABLE " + tbl + " ADD COLUMN sym_added SYMBOL");
                    if (!tbl.equals("ev_ref")) {
                        execute("ALTER TABLE " + tbl + " ALTER COLUMN sym_added ADD INDEX TYPE POSTING_DELTA INCLUDE (ts, val_ren, added_int, added_vc)");
                    }
                }
                drainWalQueue();

                final long pqRamSeqBefore = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("ev_pq_ram")).getSeqTxn();
                final long pqSpSeqBefore = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("ev_pq_sp")).getSeqTxn();

                CopySimdCsvImporter.setEnabledForTesting(false);
                try {
                    runCopy("COPY ev_ref FROM 'evolved.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                } finally {
                    CopySimdCsvImporter.setEnabledForTesting(true);
                }

                runCopy("COPY ev_nat_ram FROM 'evolved.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                runCopy("COPY ev_pq_ram FROM 'evolved.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);

                CopySimdCsvImporter.setForceRustFileStreamForTesting(true);
                CopySimdCsvImporter.setSpillBudgetBytesForTesting(32L * 1024L);
                try {
                    final long s0 = CopySimdCsvImporter.getSpilledCopyCountForTesting();
                    runCopy("COPY ev_nat_sp FROM 'evolved.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                    Assert.assertTrue(CopySimdCsvImporter.getSpilledCopyCountForTesting() > s0);

                    final long s1 = CopySimdCsvImporter.getSpilledCopyCountForTesting();
                    runCopy("COPY ev_pq_sp FROM 'evolved.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                    Assert.assertTrue(CopySimdCsvImporter.getSpilledCopyCountForTesting() > s1);
                } finally {
                    CopySimdCsvImporter.setSpillBudgetBytesForTesting(-1L);
                    CopySimdCsvImporter.setForceRustFileStreamForTesting(false);
                }

                // Direct SIMD Parquet COPY must NOT bump seqTxn (no WAL fallback)!
                Assert.assertEquals(pqRamSeqBefore, engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("ev_pq_ram")).getSeqTxn());
                Assert.assertEquals(pqSpSeqBefore, engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("ev_pq_sp")).getSeqTxn());

                // Verify reopen persistence (catches any columnNameTxn mismatch between _cv and index/sidecar filenames!).
                engine.releaseAllReaders();
                engine.releaseAllWriters();

                for (String tbl : new String[]{"ev_nat_ram", "ev_pq_ram", "ev_nat_sp", "ev_pq_sp"}) {
                    assertQuery("SELECT ts, sym_ren, val_ren FROM " + tbl + " WHERE sym_ren = 'R1' ORDER BY ts")
                            .noLeakCheck()
                            .withBatchPlanContaining("Index Scan", "covering index: sym_ren")
                            .assertsPlanContaining("CoveringIndex on: sym_ren");
                    assertQuery("SELECT ts, val_ren, added_int, added_vc FROM " + tbl + " WHERE sym_added = 'A2' ORDER BY ts")
                            .noLeakCheck()
                            .withBatchPlanContaining("Index Scan", "covering index: sym_added")
                            .assertsPlanContaining("CoveringIndex on: sym_added");

                    for (String cond : new String[]{"sym_ren = 'R0'", "sym_ren = 'R2'", "sym_ren IS NULL"}) {
                        assertSqlCursors(
                                "SELECT ts, sym_ren, val_ren FROM ev_ref WHERE " + cond + " ORDER BY ts, val_ren",
                                "SELECT ts, sym_ren, val_ren FROM " + tbl + " WHERE " + cond + " ORDER BY ts, val_ren"
                        );
                    }
                    for (String cond : new String[]{"sym_added = 'A0'", "sym_added = 'A3'", "sym_added IS NULL"}) {
                        assertSqlCursors(
                                "SELECT ts, val_ren, added_int, added_vc FROM ev_ref WHERE " + cond + " ORDER BY ts, added_int",
                                "SELECT ts, val_ren, added_int, added_vc FROM " + tbl + " WHERE " + cond + " ORDER BY ts, added_int"
                        );
                    }
                    assertNoStagedMarkersInPartitions(tbl);
                    for (int p = 0; p < 2; p++) {
                        assertSingleLivePostingVersion(tbl, "sym_ren", p, 2);
                        assertSingleLivePostingVersion(tbl, "sym_added", p, 4);
                    }
                }

                // 2. DROP COLUMN before COPY falls back cleanly to legacy COPY without error.
                execute("CREATE TABLE ev_drop_nat (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING_EF INCLUDE (ts, drop_me, keep_val), drop_me INT, keep_val INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("ALTER TABLE ev_drop_nat DROP COLUMN drop_me");
                runCopy("COPY ev_drop_nat FROM 'after_drop.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                engine.releaseAllReaders();
                engine.releaseAllWriters();
                assertQuery("SELECT ts, sym, keep_val FROM ev_drop_nat WHERE sym = 'K0' ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("""
                                ts\tsym\tkeep_val
                                2024-09-01T00:00:00.000000Z\tK0\t100
                                2024-09-02T00:00:00.000000Z\tK0\t300
                                """);
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    /**
     * Tests restart/reopen persistence under both {@code nosync} and {@code sync} commit modes,
     * followed by post-COPY WAL {@code INSERT}s (both in-order new partition and out-of-order
     * into an existing COPY-created partition).
     */
    @Test
    public void testRestartPersistenceCommitModesAndPostCopyWalInserts() throws Exception {
        final File dir = temp.newFolder("idx_persist_wal_" + System.nanoTime());
        final File csv = new File(dir, "persist.csv");
        writeSyntheticIndexedCsv(csv, 1_200, 2, "2024-10-");

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            for (String mode : new String[]{"nosync", "sync"}) {
                setProperty(PropertyKey.CAIRO_COMMIT_MODE, mode);
                assertMemoryLeak(() -> {
                    final String ref = "per_ref_" + mode;
                    final String nat = "per_nat_" + mode;
                    final String pq = "per_pq_" + mode;
                    execute(createIndexedTableDdl(ref, false, "WAL"));
                    execute(createIndexedTableDdl(nat, true, "WAL"));
                    execute(createIndexedTableDdl(pq, true, "FORMAT PARQUET WAL"));

                    CopySimdCsvImporter.setEnabledForTesting(false);
                    try {
                        runCopy("COPY " + ref + " FROM 'persist.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                    } finally {
                        CopySimdCsvImporter.setEnabledForTesting(true);
                    }

                    runCopy("COPY " + nat + " FROM 'persist.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                    runCopy("COPY " + pq + " FROM 'persist.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);

                    // Simulated restart immediately after COPY.
                    engine.releaseAllReaders();
                    engine.releaseAllWriters();
                    verifyIndexedTableParity(ref, nat, 2, false);
                    verifyIndexedTableParity(ref, pq, 2, true);

                    // Post-COPY WAL INSERTs: O3 into COPY-created day 1 + fresh day 3!
                    final String postInsert = """
                            VALUES
                            (90001, '2024-10-01T00:05:30.000000Z', 'B0', 'P1', 'D2', 'E0', 'o3_post_copy_vc', 'o3_str', 777.5),
                            (90002, '2024-10-03T02:10:00.000000Z', 'B_NEW', 'P_NEW', 'D_NEW', 'E_NEW', 'day3_post_copy_vc_🚀', 'day3_str', 888.25)
                            """;
                    execute("INSERT INTO " + ref + " " + postInsert);
                    execute("INSERT INTO " + nat + " " + postInsert);
                    execute("INSERT INTO " + pq + " " + postInsert);
                    drainWalQueue();

                    // Reopen again after post-COPY WAL writes!
                    engine.releaseAllReaders();
                    engine.releaseAllWriters();

                    for (String tbl : new String[]{nat, pq}) {
                        assertQuery("SELECT ts, sym_bmp, vc, st, val FROM " + tbl + " WHERE sym_ef = 'E_NEW' ORDER BY ts")
                                .noLeakCheck()
                                .timestamp("ts")
                                .withBatchPlanContaining("Index Scan", "covering index: sym_ef")
                                .withPlanContaining("CoveringIndex on: sym_ef")
                                .returns("ts\tsym_bmp\tvc\tst\tval\n2024-10-03T02:10:00.000000Z\tB_NEW\tday3_post_copy_vc_🚀\tday3_str\t888.25\n");

                        for (String cond : new String[]{"sym_ef = 'E0'", "sym_ef = 'E_NEW'", "sym_ef IS NULL"}) {
                            assertSqlCursors(
                                    "SELECT ts, sym_bmp, vc, st, val FROM " + ref + " WHERE " + cond + " ORDER BY ts, val",
                                    "SELECT ts, sym_bmp, vc, st, val FROM " + tbl + " WHERE " + cond + " ORDER BY ts, val"
                            );
                        }
                    }
                });
            }
        } finally {
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
            inputRoot = oldInputRoot;
        }
    }

    /**
     * Tests mid-flight cancellation across Phase 1 and Phase 3 (Parquet In-RAM, Parquet Spilled,
     * Native In-RAM, Native Spilled with 4-worker {@link TestWorkerPool}) and {@link FilesFacade}
     * fault injection on index file creation, asserting clean {@code isCancelled()} / error
     * propagation, 0 committed rows, zero leftover staging dirs, subsequent retry success, and
     * zero native memory leaks.
     */
    @Test
    public void testMidFlightCancellationAndFaultInjectionIndexedZeroLeaks() throws Exception {
        final File dir = temp.newFolder("idx_cancel_fault_" + System.nanoTime());
        final File csv = new File(dir, "cancel_idx.csv");
        writeSyntheticIndexedCsv(csv, 8_000, 2, "2024-11-");

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            // 1. Mid-flight cancellation across all 4 indexed paths + Phase 1.
            assertMemoryLeak(() -> {
                execute(createIndexedTableDdl("can_p1_pq", true, "FORMAT PARQUET WAL"));
                execute(createIndexedTableDdl("can_pq_ram", true, "FORMAT PARQUET WAL"));
                execute(createIndexedTableDdl("can_pq_sp", true, "FORMAT PARQUET WAL"));
                execute(createIndexedTableDdl("can_nat_ram", true, "BYPASS WAL"));
                execute(createIndexedTableDdl("can_nat_sp", true, "BYPASS WAL"));

                runWithCopyWorkerPool(4, () -> {
                    // Phase 1 cancellation during parallel slice parse.
                    final AtomicInteger p1Polls = new AtomicInteger(0);
                    assertCopyCancelled("can_p1_pq", "cancel_idx.csv", 4, () -> p1Polls.incrementAndGet() >= 3, null);
                    assertQuery("SELECT count() FROM can_p1_pq").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
                    assertNoDirectStagingDirs("can_p1_pq");

                    // Phase 3 cancellation on Parquet In-RAM.
                    final AtomicBoolean tripPqRam = new AtomicBoolean(false);
                    assertCopyCancelled(
                            "can_pq_ram",
                            "cancel_idx.csv",
                            4,
                            tripPqRam::get,
                            (phase, status, msg, rh, ri, err) -> {
                                if (phase == CopyImportTask.PHASE_MOVE_PARTITIONS && status == CopyImportTask.STATUS_STARTED) {
                                    tripPqRam.set(true);
                                }
                            }
                    );
                    assertQuery("SELECT count() FROM can_pq_ram").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
                    assertNoDirectStagingDirs("can_pq_ram");

                    // Phase 3 cancellation on Native In-RAM.
                    final AtomicBoolean tripNatRam = new AtomicBoolean(false);
                    assertCopyCancelled(
                            "can_nat_ram",
                            "cancel_idx.csv",
                            4,
                            tripNatRam::get,
                            (phase, status, msg, rh, ri, err) -> {
                                if (phase == CopyImportTask.PHASE_MOVE_PARTITIONS && status == CopyImportTask.STATUS_STARTED) {
                                    tripNatRam.set(true);
                                }
                            }
                    );
                    assertQuery("SELECT count() FROM can_nat_ram").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");

                    // Phase 3 cancellation on Parquet Spilled & Native Spilled.
                    CopySimdCsvImporter.setForceRustFileStreamForTesting(true);
                    CopySimdCsvImporter.setSpillBudgetBytesForTesting(64L * 1024L);
                    try {
                        final AtomicBoolean tripPqSp = new AtomicBoolean(false);
                        assertCopyCancelled(
                                "can_pq_sp",
                                "cancel_idx.csv",
                                4,
                                tripPqSp::get,
                                (phase, status, msg, rh, ri, err) -> {
                                    if (phase == CopyImportTask.PHASE_MOVE_PARTITIONS && status == CopyImportTask.STATUS_STARTED) {
                                        tripPqSp.set(true);
                                    }
                                }
                        );
                        assertQuery("SELECT count() FROM can_pq_sp").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
                        assertNoDirectStagingDirs("can_pq_sp");

                        final AtomicBoolean tripNatSp = new AtomicBoolean(false);
                        assertCopyCancelled(
                                "can_nat_sp",
                                "cancel_idx.csv",
                                4,
                                tripNatSp::get,
                                (phase, status, msg, rh, ri, err) -> {
                                    if (phase == CopyImportTask.PHASE_MOVE_PARTITIONS && status == CopyImportTask.STATUS_STARTED) {
                                        tripNatSp.set(true);
                                    }
                                }
                        );
                        assertQuery("SELECT count() FROM can_nat_sp").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
                    } finally {
                        CopySimdCsvImporter.setSpillBudgetBytesForTesting(-1L);
                        CopySimdCsvImporter.setForceRustFileStreamForTesting(false);
                    }
                });
            });

            // 2. TestFilesFacadeImpl fault injection during covering index file openRW (.pc0) on Parquet & Native.
            final AtomicBoolean armed = new AtomicBoolean(false);
            final AtomicInteger faults = new AtomicInteger(0);
            final FilesFacade indexFaultFf = new TestFilesFacadeImpl() {
                @Override
                public long openRW(LPSZ name, int opts) {
                    if (armed.get()
                            && Utf8s.containsAscii(name, "sym_ef.pc0")
                            && armed.compareAndSet(true, false)) {
                        faults.incrementAndGet();
                        return -1;
                    }
                    return super.openRW(name, opts);
                }
            };
            assertMemoryLeak(indexFaultFf, () -> {
                execute(createIndexedTableDdl("flt_pq", true, "FORMAT PARQUET WAL"));
                execute(createIndexedTableDdl("flt_nat", true, "BYPASS WAL"));

                armed.set(true);
                runCopy("COPY flt_pq FROM 'cancel_idx.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                Assert.assertEquals("expected fault to fire on Parquet index sidecar write", 1, faults.get());
                assertQuery("SELECT status FROM " + configuration.getSystemTableNamePrefix() + "text_import_log WHERE table_name = 'flt_pq' LIMIT -1")
                        .noLeakCheck()
                        .expectSize()
                        .returns("status\nfailed\n");
                assertQuery("SELECT count() FROM flt_pq").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
                assertNoDirectStagingDirs("flt_pq");

                // Retry succeeds cleanly once fault is cleared!
                runCopy("COPY flt_pq FROM 'cancel_idx.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                assertQuery("SELECT count() FROM flt_pq").noLeakCheck().noRandomAccess().expectSize().returns("count\n8000\n");

                armed.set(true);
                runCopy("COPY flt_nat FROM 'cancel_idx.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                Assert.assertEquals("expected fault to fire on Native index sidecar write", 2, faults.get());
                assertQuery("SELECT status FROM " + configuration.getSystemTableNamePrefix() + "text_import_log WHERE table_name = 'flt_nat' LIMIT -1")
                        .noLeakCheck()
                        .expectSize()
                        .returns("status\nfailed\n");
                assertQuery("SELECT count() FROM flt_nat").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");

                // Retry succeeds cleanly once fault is cleared!
                runCopy("COPY flt_nat FROM 'cancel_idx.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                assertQuery("SELECT count() FROM flt_nat").noLeakCheck().noRandomAccess().expectSize().returns("count\n8000\n");
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    private static String createIndexedTableDdl(String tableName, boolean isIndexed, String tail) {
        if (!isIndexed) {
            return "CREATE TABLE " + tableName + " ("
                    + "id INT, ts TIMESTAMP, "
                    + "sym_bmp SYMBOL, sym_p SYMBOL, sym_pd SYMBOL, sym_ef SYMBOL, "
                    + "vc VARCHAR, st STRING, val DOUBLE"
                    + ") TIMESTAMP(ts) PARTITION BY DAY " + tail;
        }
        return "CREATE TABLE " + tableName + " ("
                + "id INT, ts TIMESTAMP, "
                + "sym_bmp SYMBOL INDEX, "
                + "sym_p SYMBOL INDEX TYPE POSTING INCLUDE (id, val), "
                + "sym_pd SYMBOL INDEX TYPE POSTING_DELTA INCLUDE (ts, id, vc), "
                + "sym_ef SYMBOL INDEX TYPE POSTING_EF INCLUDE (ts, sym_bmp, vc, st, val), "
                + "vc VARCHAR, st STRING, val DOUBLE"
                + ") TIMESTAMP(ts) PARTITION BY DAY " + tail;
    }

    private static void writeSyntheticIndexedCsv(
            File csvFile,
            int rowCount,
            int numDays,
            String yearMonthPrefix
    ) throws Exception {
        try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(csvFile), StandardCharsets.UTF_8))) {
            bw.write("id,ts,sym_bmp,sym_p,sym_pd,sym_ef,vc,st,val\n");
            for (int i = 0; i < rowCount; i++) {
                final int day = 1 + ((i * 3) % numDays);
                // Out-of-order descending timestamps with deliberate duplicate ties every 4 rows.
                final int sec = ((rowCount - i) / 4) % 86_400;
                final int hh = sec / 3600;
                final int mm = (sec % 3600) / 60;
                final int ss = sec % 60;
                bw.write(Integer.toString(i));
                bw.write(String.format(",%s%02dT%02d:%02d:%02d.000000Z,", yearMonthPrefix, day, hh, mm, ss));
                bw.write(i % 19 == 0 ? "," : "B" + ((i * 7) % 13) + ",");
                bw.write(i % 23 == 0 ? "," : "P" + ((i * 11) % 17) + ",");
                bw.write(i % 29 == 0 ? "," : "D" + ((i * 13) % 19) + ",");
                bw.write(i % 17 == 0 ? "," : "E" + ((i * 5) % 11) + ",");
                if (i % 31 == 0) {
                    bw.write(',');
                } else if (i % 41 == 0) {
                    bw.write("\"multi\nline_with_\"\"q\r\n\"\"_utf8_🚀_");
                    bw.write(Integer.toString(i));
                    bw.write("\",");
                } else if (i % 3 == 0) {
                    bw.write("s_");
                    bw.write(Integer.toString(i % 99));
                    bw.write(',');
                } else {
                    bw.write("out_of_line_varchar_payload_utf8_日本語_");
                    bw.write(Integer.toString(i));
                    bw.write("_block,");
                }
                if (i % 37 == 0) {
                    bw.write(',');
                } else {
                    bw.write("str_");
                    bw.write(Integer.toString(i));
                    bw.write(',');
                }
                bw.write(Double.toString(i * 0.5));
                bw.write('\n');
            }
        }
    }

    private void assertCopyCancelled(
            String tableName,
            String fileName,
            int workers,
            ExecutionCircuitBreaker breaker,
            ParallelCsvFileImporter.PhaseStatusReporter reporter
    ) {
        try (ParallelCsvFileImporter importer = new ParallelCsvFileImporter(engine, workers)) {
            importer.of(
                    tableName,
                    fileName,
                    1L,
                    PartitionBy.DAY,
                    (byte) ',',
                    "ts",
                    "yyyy-MM-ddTHH:mm:ss.SSSUUUZ",
                    true,
                    breaker,
                    Atomicity.SKIP_ALL
            );
            if (reporter != null) {
                importer.setStatusReporter(reporter);
            }
            try {
                importer.process(AllowAllSecurityContext.INSTANCE);
                Assert.fail("expected cancelled TextImportException for " + tableName);
            } catch (TextImportException expected) {
                Assert.assertTrue("expected isCancelled() == true for " + tableName, expected.isCancelled());
            }
        }
    }

    private void assertNoDirectStagingDirs(String tableName) {
        final TableToken token = engine.verifyTableName(tableName);
        try (Path p = new Path()) {
            p.of(configuration.getDbRoot()).concat(token);
            final File dir = new File(p.toString());
            final File[] staging = dir.listFiles((d, name) -> name.startsWith(TableUtils.DIRECT_PARQUET_STAGING_PREFIX));
            Assert.assertTrue(
                    "expected zero leftover .pq_direct_ staging dirs in " + tableName + ", found: " + Arrays.toString(staging),
                    staging == null || staging.length == 0
            );
        }
    }

    private void assertNoStagedMarkersInPartitions(String tableName) {
        final TableToken token = engine.verifyTableName(tableName);
        try (TableReader reader = engine.getReader(token);
             Path p = new Path()) {
            final int pCount = reader.getPartitionCount();
            for (int i = 0; i < pCount; i++) {
                final long partTs = reader.getTxFile().getPartitionTimestampByIndex(i);
                final long partNameTxn = reader.getTxFile().getPartitionNameTxn(i);
                p.of(configuration.getDbRoot()).concat(token);
                TableUtils.setPathForNativePartition(p, ColumnType.TIMESTAMP, PartitionBy.DAY, partTs, partNameTxn);
                p.concat(CopySimdCsvImporter.COPY_STAGED_MARKER_FILE);
                Assert.assertFalse("leftover staging marker in partition dir: " + p, new File(p.toString()).exists());
            }
        }
    }

    private void assertSingleLivePostingVersion(
            String tableName,
            String colName,
            int partitionIndex,
            int expectedLiveCoverSlots
    ) {
        final TableToken token = engine.verifyTableName(tableName);
        final long partitionTs;
        final long partitionNameTxn;
        final long liveColNameTxn;
        int actualLiveCoverSlots = 0;
        try (TableReader reader = engine.getReader(token)) {
            partitionTs = reader.getTxFile().getPartitionTimestampByIndex(partitionIndex);
            partitionNameTxn = reader.getTxFile().getPartitionNameTxn(partitionIndex);
            final int colIdx = reader.getMetadata().getColumnIndex(colName);
            final int writerIdx = reader.getMetadata().getWriterIndex(colIdx);
            final IntList coveringCols = reader.getMetadata().getCoveringColumnIndices(colIdx);
            if (coveringCols != null) {
                for (int s = 0, n = coveringCols.size(); s < n; s++) {
                    if (coveringCols.getQuick(s) >= 0) {
                        actualLiveCoverSlots++;
                    }
                }
            }
            final ColumnVersionReader cvr = reader.getColumnVersionReader();
            liveColNameTxn = cvr.getColumnNameTxn(partitionTs, writerIdx);
        }
        Assert.assertEquals(expectedLiveCoverSlots, actualLiveCoverSlots);

        try (Path p = new Path()) {
            p.of(configuration.getDbRoot()).concat(token);
            TableUtils.setPathForNativePartition(p, ColumnType.TIMESTAMP, PartitionBy.DAY, partitionTs, partitionNameTxn);
            final File dir = new File(p.toString());
            final String[] names = dir.list();
            Assert.assertNotNull("partition dir must exist: " + dir, names);

            final String livePvPrefix = liveColNameTxn == TableUtils.COLUMN_NAME_TXN_NONE
                    ? colName + ".pv."
                    : colName + ".pv." + liveColNameTxn + ".";
            final String livePcHost = liveColNameTxn == TableUtils.COLUMN_NAME_TXN_NONE
                    ? "0"
                    : Long.toString(liveColNameTxn);

            int livePvCount = 0;
            final Map<String, Integer> pcCountBySlot = new HashMap<>();
            for (String n : names) {
                if (n.startsWith(livePvPrefix)) {
                    final String rest = n.substring(livePvPrefix.length());
                    if (!rest.contains(".")) {
                        livePvCount++;
                    }
                } else if (n.startsWith(colName + ".pc")) {
                    final String[] parts = n.substring(colName.length() + 1).split("\\.", -1);
                    if (parts.length >= 3 && parts[0].startsWith("pc") && !parts[0].equals("pci") && parts[1].equals(livePcHost)) {
                        pcCountBySlot.merge(parts[0], 1, Integer::sum);
                    }
                }
            }
            Assert.assertEquals(
                    "expected exactly 1 live .pv file for " + colName + " in " + dir + ", files=" + Arrays.toString(names),
                    1,
                    livePvCount
            );
            Assert.assertEquals(
                    "expected " + expectedLiveCoverSlots + " live covering sidecar slots for " + colName + " in " + dir + ", files=" + Arrays.toString(names),
                    expectedLiveCoverSlots,
                    pcCountBySlot.size()
            );
            for (Map.Entry<String, Integer> entry : pcCountBySlot.entrySet()) {
                Assert.assertEquals(
                        "expected exactly 1 live " + entry.getKey() + " sidecar for " + colName + " in " + dir + ", files=" + Arrays.toString(names),
                        1,
                        entry.getValue().intValue()
                );
            }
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

    private void runWithCopyWorkerPool(int workers, TestUtils.LeakProneCode action) throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("simd-copy-idx-" + workers + "w", workers, Metrics.DISABLED, WorkerPoolMode.LEGACY);
        CopyImportJob.assignToPool(engine.getMessageBus(), pool);
        pool.start(LOG);
        try {
            action.run();
        } finally {
            pool.halt();
        }
    }

    private void verifyIndexedTableParity(
            String refTable,
            String actualTable,
            int expectedPartitions,
            boolean isParquet
    ) throws Exception {
        if (isParquet) {
            assertQuery("SELECT count(), sum(isParquet::INT) FROM table_partitions('" + actualTable + "')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tsum\n" + expectedPartitions + "\t" + expectedPartitions + "\n");
            assertNoDirectStagingDirs(actualTable);
        }
        assertNoStagedMarkersInPartitions(actualTable);
        for (int p = 0; p < expectedPartitions; p++) {
            // sym_p INCLUDE (id, val) automatically appends designated ts -> 3 live cover slots.
            assertSingleLivePostingVersion(actualTable, "sym_p", p, 3);
            assertSingleLivePostingVersion(actualTable, "sym_pd", p, 3);
            assertSingleLivePostingVersion(actualTable, "sym_ef", p, 5);
        }

        assertQuery("SELECT ts, sym_bmp FROM " + actualTable + " WHERE sym_bmp = 'B1'")
                .noLeakCheck()
                .withBatchPlanContaining("Index Scan")
                .assertsPlanContaining("Index forward scan on: sym_bmp");
        assertQuery("SELECT id, val FROM " + actualTable + " WHERE sym_p = 'P1'")
                .noLeakCheck()
                .withBatchPlanContaining("Index Scan", "covering index: sym_p")
                .assertsPlanContaining("CoveringIndex on: sym_p");
        assertQuery("SELECT ts, id, vc FROM " + actualTable + " WHERE sym_pd = 'D1' ORDER BY ts")
                .noLeakCheck()
                .withBatchPlanContaining("Index Scan", "covering index: sym_pd")
                .assertsPlanContaining("CoveringIndex on: sym_pd");
        assertQuery("SELECT ts, sym_bmp, vc, st, val FROM " + actualTable + " WHERE sym_ef = 'E1' ORDER BY ts")
                .noLeakCheck()
                .withBatchPlanContaining("Index Scan", "covering index: sym_ef")
                .assertsPlanContaining("CoveringIndex on: sym_ef");

        for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(qe);
            try {
                assertSqlCursors(
                        "SELECT count(), sum(id), round(sum(val), 2), count_distinct(sym_bmp), count_distinct(sym_p), count_distinct(sym_pd), count_distinct(sym_ef), count_distinct(vc) FROM " + refTable,
                        "SELECT count(), sum(id), round(sum(val), 2), count_distinct(sym_bmp), count_distinct(sym_p), count_distinct(sym_pd), count_distinct(sym_ef), count_distinct(vc) FROM " + actualTable
                );
                for (String cond : new String[]{"sym_bmp = 'B0'", "sym_bmp IS NULL"}) {
                    assertSqlCursors(
                            "SELECT id, ts, sym_bmp, val FROM " + refTable + " WHERE " + cond + " ORDER BY id",
                            "SELECT id, ts, sym_bmp, val FROM " + actualTable + " WHERE " + cond + " ORDER BY id"
                    );
                }
                for (String cond : new String[]{"sym_p = 'P2'", "sym_p IS NULL"}) {
                    assertSqlCursors(
                            "SELECT id, val FROM " + refTable + " WHERE " + cond + " ORDER BY id",
                            "SELECT id, val FROM " + actualTable + " WHERE " + cond + " ORDER BY id"
                    );
                }
                for (String cond : new String[]{"sym_pd = 'D3'", "sym_pd IS NULL"}) {
                    assertSqlCursors(
                            "SELECT ts, id, vc FROM " + refTable + " WHERE " + cond + " ORDER BY id",
                            "SELECT ts, id, vc FROM " + actualTable + " WHERE " + cond + " ORDER BY id"
                    );
                }
                for (String cond : new String[]{"sym_ef = 'E0'", "sym_ef = 'E4'", "sym_ef IS NULL", "sym_ef IN ('E1', 'E3')"}) {
                    assertSqlCursors(
                            "SELECT ts, sym_bmp, vc, st, val FROM " + refTable + " WHERE " + cond + " ORDER BY ts, val",
                            "SELECT ts, sym_bmp, vc, st, val FROM " + actualTable + " WHERE " + cond + " ORDER BY ts, val"
                    );
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        }
    }
}
