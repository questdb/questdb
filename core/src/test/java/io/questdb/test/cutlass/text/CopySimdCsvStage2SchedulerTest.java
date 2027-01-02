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
import io.questdb.cairo.BulkParallelRunner;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ParquetWindowEncodeScheduler;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.ExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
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
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Deterministic tests for Stage-2 LPT flat work-stealing scheduling, bounded active partitions,
 * small-partition inline tail draining, self-tuning RAM-first spill budgets, consume-once RAM
 * spill blocks, bounded buffer retention (realloc guard), mid-Stage-2 cancellation, and
 * fault injection across {@code FORMAT PARQUET} and {@code FORMAT NATIVE}.
 */
public class CopySimdCsvStage2SchedulerTest extends AbstractCairoTest {
    private static final long GIB = 1024L * 1024L * 1024L;
    private static final long MIB = 1024L * 1024L;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        inputRoot = TestUtils.unchecked(() -> temp.newFolder("simd_stage2_in_" + System.nanoTime()).getAbsolutePath());
        inputWorkRoot = TestUtils.unchecked(() -> temp.newFolder("simd_stage2_work_" + System.nanoTime()).getAbsolutePath());
        AbstractCairoTest.setUpStatic();
    }

    @After
    public void resetTestOverrides() {
        CopySimdCsvImporter.setEnabledForTesting(true);
        CopySimdCsvImporter.setForceRustFileStreamForTesting(false);
        CopySimdCsvImporter.setSpillBudgetBytesForTesting(-1L);
        CopySimdCsvImporter.setRamSpillBudgetBytesForTesting(-1L);
        Unsafe.setRssMemLimit(0L);
    }

    @Test
    public void testEndToEndReallocRegressionGuardAndZeroNativeParallelImportLeak() throws Exception {
        final File dir = temp.newFolder("stage2_realloc_guard_" + System.nanoTime());
        final File csv = new File(dir, "multi_spill_realloc.csv");
        // ~20 MiB unsorted CSV (120_000 rows) across 4 days with out-of-line VARCHAR, STRING, and
        // SYMBOL so 2 workers with 8 MiB total spill budget (4 MiB per worker >= 4 MiB threshold!)
        // genuinely trigger multi-cycle Stage-1 buffer retention, consume-once RAM blocks, and
        // Stage-2 chunk buffer retention.
        final int totalRows = 120_000;
        try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(csv), StandardCharsets.UTF_8))) {
            bw.write("id,ts,sym,vc,st,val\n");
            for (int i = 0; i < totalRows; i++) {
                final int day = 1 + ((i * 3) % 4);
                final int sec = ((totalRows - i) * 2) % 86_400;
                bw.write(Integer.toString(i));
                bw.write(String.format(",2024-06-%02dT%02d:%02d:%02d.%06dZ,", day, sec / 3600, (sec % 3600) / 60, sec % 60, (i * 19) % 1_000_000));
                bw.write(i % 23 == 0 ? "," : "sym_" + (i % 127) + ",");
                if (i % 19 == 0) {
                    bw.write(',');
                } else {
                    bw.write("out_of_line_varchar_payload_for_realloc_guard_utf8_🚀_");
                    bw.write(Integer.toString(i));
                    bw.write("_end,");
                }
                if (i % 29 == 0) {
                    bw.write(',');
                } else {
                    bw.write("string_payload_value_");
                    bw.write(Integer.toString(i));
                    bw.write("_tail,");
                }
                bw.write(Double.toString(i * 0.125));
                bw.write('\n');
            }
        }
        Assert.assertTrue("CSV must exceed 12 MiB so 2 workers spill multiple 4 MiB cycles", csv.length() > 12L * MIB);

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE rg_pq (id INT, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, st STRING, val DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                execute("CREATE TABLE rg_nat (id INT, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, st STRING, val DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

                // 8 MiB total across 2 workers => 4 MiB/worker >= 4 MiB retention threshold!
                CopySimdCsvImporter.setForceRustFileStreamForTesting(true);
                CopySimdCsvImporter.setSpillBudgetBytesForTesting(8L * MIB);
                CopySimdCsvImporter.setRamSpillBudgetBytesForTesting(128L * MIB);
                try {
                    runWithCopyWorkerPool(2, () -> {
                        final long spillsBeforePq = CopySimdCsvImporter.getSpilledCopyCountForTesting();
                        final long reallocsBeforePq = Unsafe.getReallocCount();
                        runCopy("COPY rg_pq FROM 'multi_spill_realloc.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                        final long pqReallocDelta = Unsafe.getReallocCount() - reallocsBeforePq;
                        Assert.assertTrue("expected rg_pq to spill", CopySimdCsvImporter.getSpilledCopyCountForTesting() > spillsBeforePq);
                        Assert.assertTrue(
                                "expected tightly bounded reallocs with Stage-1/Stage-2 retention on Parquet COPY, got " + pqReallocDelta,
                                pqReallocDelta < 12_000L
                        );
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARALLEL_IMPORT));

                        final long spillsBeforeNat = CopySimdCsvImporter.getSpilledCopyCountForTesting();
                        final long reallocsBeforeNat = Unsafe.getReallocCount();
                        runCopy("COPY rg_nat FROM 'multi_spill_realloc.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                        final long natReallocDelta = Unsafe.getReallocCount() - reallocsBeforeNat;
                        Assert.assertTrue("expected rg_nat to spill", CopySimdCsvImporter.getSpilledCopyCountForTesting() > spillsBeforeNat);
                        Assert.assertTrue(
                                "expected tightly bounded reallocs with Stage-1/Stage-2 retention on Native COPY, got " + natReallocDelta,
                                natReallocDelta < 12_000L
                        );
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARALLEL_IMPORT));
                    });
                } finally {
                    CopySimdCsvImporter.setSpillBudgetBytesForTesting(-1L);
                    CopySimdCsvImporter.setRamSpillBudgetBytesForTesting(-1L);
                    CopySimdCsvImporter.setForceRustFileStreamForTesting(false);
                }

                assertAscendingTimestamps("rg_pq", totalRows);
                assertAscendingTimestamps("rg_nat", totalRows);
                assertQueryEnginesParity(
                        "SELECT count(), sum(id), round(sum(val), 2), count_distinct(sym), count_distinct(vc), count_distinct(st) FROM rg_pq",
                        "SELECT count(), sum(id), round(sum(val), 2), count_distinct(sym), count_distinct(vc), count_distinct(st) FROM rg_nat"
                );
                assertNoDirectStagingDirs("rg_pq");
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testMidStage2CancelAndFaultInjectionMultiActiveSlotsZeroLeak() throws Exception {
        final File dir = temp.newFolder("stage2_cancel_fault_" + System.nanoTime());
        final File csv = new File(dir, "multi_part_cancel.csv");
        // 12 days so activePartCap > 1 with 4 workers (multiple active slots in flight simultaneously).
        writeSkewedMultiPartitionCsv(csv, 12, 16_000, 3);

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            // 1. Mid-Stage-2 cancellation across all 4 Stage-2 paths (In-RAM & Spilled, Parquet & Native).
            assertMemoryLeak(() -> {
                execute(createIndexedSchemaDdl("c_pq_ram", "FORMAT PARQUET WAL"));
                execute(createIndexedSchemaDdl("c_pq_sp", "FORMAT PARQUET WAL"));
                execute(createIndexedSchemaDdl("c_nat_ram", "BYPASS WAL"));
                execute(createIndexedSchemaDdl("c_nat_sp", "BYPASS WAL"));

                runWithCopyWorkerPool(4, () -> {
                    // Cancel mid-Stage-2 on In-RAM Parquet & In-RAM Native after PHASE_MOVE_PARTITIONS begins.
                    for (String tbl : new String[]{"c_pq_ram", "c_nat_ram"}) {
                        final AtomicBoolean inStage2 = new AtomicBoolean(false);
                        final AtomicInteger stage2Polls = new AtomicInteger(0);
                        assertCopyCancelled(
                                tbl,
                                "multi_part_cancel.csv",
                                4,
                                () -> inStage2.get() && stage2Polls.incrementAndGet() >= 2,
                                (phase, status, msg, rh, ri, err) -> {
                                    if (phase == CopyImportTask.PHASE_MOVE_PARTITIONS && status == CopyImportTask.STATUS_STARTED) {
                                        inStage2.set(true);
                                    }
                                }
                        );
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARALLEL_IMPORT));
                        assertQuery("SELECT count() FROM " + tbl).noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
                        if (tbl.contains("_pq_")) {
                            assertNoDirectStagingDirs(tbl);
                        }
                    }

                    // Cancel mid-Stage-2 on RAM-first Spilled Parquet & Spilled Native with activePartCap > 1.
                    CopySimdCsvImporter.setForceRustFileStreamForTesting(true);
                    CopySimdCsvImporter.setSpillBudgetBytesForTesting(96L * 1024L);
                    CopySimdCsvImporter.setRamSpillBudgetBytesForTesting(64L * MIB);
                    try {
                        for (String tbl : new String[]{"c_pq_sp", "c_nat_sp"}) {
                            final AtomicBoolean inStage2 = new AtomicBoolean(false);
                            final AtomicInteger stage2Polls = new AtomicInteger(0);
                            assertCopyCancelled(
                                    tbl,
                                    "multi_part_cancel.csv",
                                    4,
                                    () -> inStage2.get() && stage2Polls.incrementAndGet() >= 2,
                                    (phase, status, msg, rh, ri, err) -> {
                                        if (phase == CopyImportTask.PHASE_MOVE_PARTITIONS && status == CopyImportTask.STATUS_STARTED) {
                                            inStage2.set(true);
                                        }
                                    }
                            );
                            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARALLEL_IMPORT));
                            assertQuery("SELECT count() FROM " + tbl).noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
                            if (tbl.contains("_pq_")) {
                                assertNoDirectStagingDirs(tbl);
                            }
                        }
                    } finally {
                        CopySimdCsvImporter.setSpillBudgetBytesForTesting(-1L);
                        CopySimdCsvImporter.setRamSpillBudgetBytesForTesting(-1L);
                        CopySimdCsvImporter.setForceRustFileStreamForTesting(false);
                    }
                });
            });

            // 2. TestFilesFacadeImpl fault injection mid-Stage-2 on Spilled Parquet & Spilled Native
            //    (failing on the 3rd partition index file write so sibling active slots are concurrently running!).
            final AtomicBoolean isFaultArmed = new AtomicBoolean(false);
            final AtomicInteger seenIndexOpens = new AtomicInteger(0);
            final AtomicInteger injectedFaults = new AtomicInteger(0);
            final FilesFacade faultFf = new TestFilesFacadeImpl() {
                @Override
                public long openRW(LPSZ name, int opts) {
                    if (isFaultArmed.get()
                            && Utf8s.containsAscii(name, "sym_ef.pc0")
                            && seenIndexOpens.incrementAndGet() == 3
                            && isFaultArmed.compareAndSet(true, false)) {
                        injectedFaults.incrementAndGet();
                        return -1;
                    }
                    return super.openRW(name, opts);
                }
            };
            assertMemoryLeak(faultFf, () -> {
                execute(createIndexedSchemaDdl("f_pq_sp", "FORMAT PARQUET WAL"));
                execute(createIndexedSchemaDdl("f_nat_sp", "BYPASS WAL"));
                execute(createIndexedSchemaDdl("f_pq_ram", "FORMAT PARQUET WAL"));
                execute(createIndexedSchemaDdl("f_nat_ram", "BYPASS WAL"));

                runWithCopyWorkerPool(4, () -> {
                    CopySimdCsvImporter.setForceRustFileStreamForTesting(true);
                    CopySimdCsvImporter.setSpillBudgetBytesForTesting(96L * 1024L);
                    CopySimdCsvImporter.setRamSpillBudgetBytesForTesting(64L * MIB);
                    try {
                        // Spilled Parquet fault -> clean failure, 0 leaks, retry succeeds!
                        seenIndexOpens.set(0);
                        isFaultArmed.set(true);
                        runCopy("COPY f_pq_sp FROM 'multi_part_cancel.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                        Assert.assertEquals(1, injectedFaults.get());
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARALLEL_IMPORT));
                        assertQuery("SELECT status FROM " + configuration.getSystemTableNamePrefix() + "text_import_log WHERE table_name = 'f_pq_sp' LIMIT -1")
                                .noLeakCheck().expectSize().returns("status\nfailed\n");
                        assertQuery("SELECT count() FROM f_pq_sp").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
                        assertNoDirectStagingDirs("f_pq_sp");

                        runCopy("COPY f_pq_sp FROM 'multi_part_cancel.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARALLEL_IMPORT));
                        assertAscendingTimestamps("f_pq_sp", 16_000);

                        // Spilled Native fault -> clean failure, 0 leaks, retry succeeds!
                        seenIndexOpens.set(0);
                        isFaultArmed.set(true);
                        runCopy("COPY f_nat_sp FROM 'multi_part_cancel.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                        Assert.assertEquals(2, injectedFaults.get());
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARALLEL_IMPORT));
                        assertQuery("SELECT status FROM " + configuration.getSystemTableNamePrefix() + "text_import_log WHERE table_name = 'f_nat_sp' LIMIT -1")
                                .noLeakCheck().expectSize().returns("status\nfailed\n");
                        assertQuery("SELECT count() FROM f_nat_sp").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");

                        runCopy("COPY f_nat_sp FROM 'multi_part_cancel.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARALLEL_IMPORT));
                        assertAscendingTimestamps("f_nat_sp", 16_000);
                    } finally {
                        CopySimdCsvImporter.setSpillBudgetBytesForTesting(-1L);
                        CopySimdCsvImporter.setRamSpillBudgetBytesForTesting(-1L);
                        CopySimdCsvImporter.setForceRustFileStreamForTesting(false);
                    }

                    // In-RAM Parquet fault -> clean failure, 0 leaks, 0 staging dirs, retry succeeds!
                    seenIndexOpens.set(0);
                    isFaultArmed.set(true);
                    runCopy("COPY f_pq_ram FROM 'multi_part_cancel.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                    Assert.assertEquals(3, injectedFaults.get());
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARALLEL_IMPORT));
                    assertQuery("SELECT status FROM " + configuration.getSystemTableNamePrefix() + "text_import_log WHERE table_name = 'f_pq_ram' LIMIT -1")
                            .noLeakCheck().expectSize().returns("status\nfailed\n");
                    assertQuery("SELECT count() FROM f_pq_ram").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
                    assertNoDirectStagingDirs("f_pq_ram");

                    runCopy("COPY f_pq_ram FROM 'multi_part_cancel.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARALLEL_IMPORT));
                    assertAscendingTimestamps("f_pq_ram", 16_000);
                    assertNoDirectStagingDirs("f_pq_ram");

                    // In-RAM Native fault -> clean failure, 0 leaks, retry succeeds!
                    seenIndexOpens.set(0);
                    isFaultArmed.set(true);
                    runCopy("COPY f_nat_ram FROM 'multi_part_cancel.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                    Assert.assertEquals(4, injectedFaults.get());
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARALLEL_IMPORT));
                    assertQuery("SELECT status FROM " + configuration.getSystemTableNamePrefix() + "text_import_log WHERE table_name = 'f_nat_ram' LIMIT -1")
                            .noLeakCheck().expectSize().returns("status\nfailed\n");
                    assertQuery("SELECT count() FROM f_nat_ram").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");

                    runCopy("COPY f_nat_ram FROM 'multi_part_cancel.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARALLEL_IMPORT));
                    assertAscendingTimestamps("f_nat_ram", 16_000);
                });
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testMultiPartitionLptSkewedAndTinyTailAllModes() throws Exception {
        final File dir = temp.newFolder("stage2_skew_matrix_" + System.nanoTime());
        final File csvP1 = new File(dir, "p1.csv");
        final File csvP4 = new File(dir, "p4.csv");
        final File csvP17 = new File(dir, "p17.csv");
        final File csvP64 = new File(dir, "p64.csv");

        // P = 1: single heavy partition (activePartCap == 1).
        writeSkewedMultiPartitionCsv(csvP1, 1, 6_000, 1);
        // P = 4: 2 heavy + 2 tiny partitions.
        writeSkewedMultiPartitionCsv(csvP4, 4, 8_000, 2);
        // P = 17: 4 heavy skewed partitions + 13 tiny inline-tail partitions (< 256 rows each).
        writeSkewedMultiPartitionCsv(csvP17, 17, 14_000, 4);
        // P = 64: 5 heavy skewed partitions + 59 tiny inline-tail partitions.
        writeSkewedMultiPartitionCsv(csvP64, 64, 18_000, 5);

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                // 1. P = 17 full matrix across FORMAT PARQUET (WAL & BYPASS WAL), FORMAT NATIVE
                //    (WAL & BYPASS WAL), indexed & non-indexed, In-RAM, RAM-first spill, and disk spill,
                //    under W = 1, W = 4 (both 0-helper inline stealing and 4-thread pool), and W = 8!
                execute(createPlainSchemaDdl("ref_p17", "BYPASS WAL"));
                CopySimdCsvImporter.setEnabledForTesting(false);
                try {
                    runCopy("COPY ref_p17 FROM 'p17.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                } finally {
                    CopySimdCsvImporter.setEnabledForTesting(true);
                }

                // 0-helper-worker inline stealing (no background TestWorkerPool) on W = 4: proves deadlock-freedom!
                execute(createIndexedSchemaDdl("p17_pq_inline_steal", "FORMAT PARQUET WAL"));
                execute(createIndexedSchemaDdl("p17_nat_inline_steal", "BYPASS WAL"));
                CopySimdCsvImporter.setForceRustFileStreamForTesting(true);
                CopySimdCsvImporter.setSpillBudgetBytesForTesting(96L * 1024L);
                CopySimdCsvImporter.setRamSpillBudgetBytesForTesting(64L * MIB);
                try {
                    runCopy("COPY p17_pq_inline_steal FROM 'p17.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                    runCopy("COPY p17_nat_inline_steal FROM 'p17.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                } finally {
                    CopySimdCsvImporter.setSpillBudgetBytesForTesting(-1L);
                    CopySimdCsvImporter.setRamSpillBudgetBytesForTesting(-1L);
                    CopySimdCsvImporter.setForceRustFileStreamForTesting(false);
                }
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARALLEL_IMPORT));
                verifyTableAgainstRef("ref_p17", "p17_pq_inline_steal", 14_000, 17, true, true);
                verifyTableAgainstRef("ref_p17", "p17_nat_inline_steal", 14_000, 17, false, true);

                // W = 1, W = 4, and W = 8 on real TestWorkerPool across In-RAM, RAM-first spill, and disk spill.
                runWithCopyWorkerPool(8, () -> {
                    execute(createPlainSchemaDdl("p17_pq_ram_w1", "FORMAT PARQUET WAL"));
                    execute(createIndexedSchemaDdl("p17_pq_ram_w8", "FORMAT PARQUET WAL"));
                    execute(createPlainSchemaDdl("p17_nat_ram_w4", "WAL"));
                    execute(createIndexedSchemaDdl("p17_nat_ram_w8", "BYPASS WAL"));

                    runCopy("COPY p17_pq_ram_w1 FROM 'p17.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 1);
                    runCopy("COPY p17_pq_ram_w8 FROM 'p17.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 8);
                    runCopy("COPY p17_nat_ram_w4 FROM 'p17.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                    drainWalQueue();
                    runCopy("COPY p17_nat_ram_w8 FROM 'p17.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 8);

                    verifyTableAgainstRef("ref_p17", "p17_pq_ram_w1", 14_000, 17, true, false);
                    verifyTableAgainstRef("ref_p17", "p17_pq_ram_w8", 14_000, 17, true, true);
                    verifyTableAgainstRef("ref_p17", "p17_nat_ram_w4", 14_000, 17, false, false);
                    verifyTableAgainstRef("ref_p17", "p17_nat_ram_w8", 14_000, 17, false, true);

                    // Disk-spill mode (ramSpillBudget = 0, rawSpillBudget = 96 KiB) with W = 8.
                    execute(createIndexedSchemaDdl("p17_pq_disk_w8", "FORMAT PARQUET WAL"));
                    execute(createIndexedSchemaDdl("p17_nat_disk_w8", "WAL"));
                    CopySimdCsvImporter.setForceRustFileStreamForTesting(true);
                    CopySimdCsvImporter.setSpillBudgetBytesForTesting(96L * 1024L);
                    CopySimdCsvImporter.setRamSpillBudgetBytesForTesting(0L);
                    try {
                        final long beforeDisk = CopySimdCsvImporter.getSpilledCopyCountForTesting();
                        runCopy("COPY p17_pq_disk_w8 FROM 'p17.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 8);
                        runCopy("COPY p17_nat_disk_w8 FROM 'p17.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 8);
                        drainWalQueue();
                        Assert.assertEquals(beforeDisk + 2L, CopySimdCsvImporter.getSpilledCopyCountForTesting());
                    } finally {
                        CopySimdCsvImporter.setSpillBudgetBytesForTesting(-1L);
                        CopySimdCsvImporter.setRamSpillBudgetBytesForTesting(-1L);
                        CopySimdCsvImporter.setForceRustFileStreamForTesting(false);
                    }
                    verifyTableAgainstRef("ref_p17", "p17_pq_disk_w8", 14_000, 17, true, true);
                    verifyTableAgainstRef("ref_p17", "p17_nat_disk_w8", 14_000, 17, false, true);

                    // 2. P = 1, P = 4, and P = 64 partitions (RAM-first spilled + In-RAM) on W = 8.
                    final String[] tags = {"p1", "p4", "p64"};
                    final String[] files = {"p1.csv", "p4.csv", "p64.csv"};
                    final int[] counts = {6_000, 8_000, 18_000};
                    final int[] partCounts = {1, 4, 64};

                    for (int i = 0; i < tags.length; i++) {
                        final String tag = tags[i];
                        final String refTbl = "ref_" + tag;
                        final String pqTbl = tag + "_pq_ramsp";
                        final String natTbl = tag + "_nat_ramsp";
                        final String pqInRam = tag + "_pq_inram";
                        final String natInRam = tag + "_nat_inram";

                        execute(createPlainSchemaDdl(refTbl, "BYPASS WAL"));
                        execute(createIndexedSchemaDdl(pqTbl, "FORMAT PARQUET WAL"));
                        execute(createIndexedSchemaDdl(natTbl, "BYPASS WAL"));
                        execute(createPlainSchemaDdl(pqInRam, "FORMAT PARQUET WAL"));
                        execute(createPlainSchemaDdl(natInRam, "BYPASS WAL"));

                        CopySimdCsvImporter.setEnabledForTesting(false);
                        try {
                            runCopy("COPY " + refTbl + " FROM '" + files[i] + "' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                        } finally {
                            CopySimdCsvImporter.setEnabledForTesting(true);
                        }

                        // In-RAM path
                        runCopy("COPY " + pqInRam + " FROM '" + files[i] + "' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 8);
                        runCopy("COPY " + natInRam + " FROM '" + files[i] + "' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 8);

                        // RAM-first spilled path
                        CopySimdCsvImporter.setForceRustFileStreamForTesting(true);
                        CopySimdCsvImporter.setSpillBudgetBytesForTesting(96L * 1024L);
                        CopySimdCsvImporter.setRamSpillBudgetBytesForTesting(64L * MIB);
                        try {
                            runCopy("COPY " + pqTbl + " FROM '" + files[i] + "' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 8);
                            runCopy("COPY " + natTbl + " FROM '" + files[i] + "' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 8);
                        } finally {
                            CopySimdCsvImporter.setSpillBudgetBytesForTesting(-1L);
                            CopySimdCsvImporter.setRamSpillBudgetBytesForTesting(-1L);
                            CopySimdCsvImporter.setForceRustFileStreamForTesting(false);
                        }

                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARALLEL_IMPORT));
                        verifyTableAgainstRef(refTbl, pqInRam, counts[i], partCounts[i], true, false);
                        verifyTableAgainstRef(refTbl, natInRam, counts[i], partCounts[i], false, false);
                        verifyTableAgainstRef(refTbl, pqTbl, counts[i], partCounts[i], true, true);
                        verifyTableAgainstRef(refTbl, natTbl, counts[i], partCounts[i], false, true);
                    }
                });
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testStage2BudgetAndActivePartCapProfiles() {
        // 1. LPT order: descending by weight, ties broken by ascending original partition index.
        Assert.assertArrayEquals(new int[0], ParquetWindowEncodeScheduler.buildLptOrder(0, new long[0]));
        Assert.assertArrayEquals(new int[]{0}, ParquetWindowEncodeScheduler.buildLptOrder(1, new long[]{42L}));
        Assert.assertArrayEquals(
                new int[]{2, 0, 4, 1, 3},
                ParquetWindowEncodeScheduler.buildLptOrder(5, new long[]{500L, 100L, 900L, 100L, 500L})
        );
        final long[] ascWeights = new long[17];
        for (int i = 0; i < 17; i++) {
            ascWeights[i] = (i + 1) * 1_000L;
        }
        final int[] ascLpt = ParquetWindowEncodeScheduler.buildLptOrder(17, ascWeights);
        for (int i = 0; i < 17; i++) {
            Assert.assertEquals(16 - i, ascLpt[i]);
        }

        // 2. Small-partition inline threshold: clamp(32_768 / max(1, colCount), 256, 4_096).
        Assert.assertEquals(4_096, ParquetWindowEncodeScheduler.smallPartitionRowThreshold(1));
        Assert.assertEquals(4_096, ParquetWindowEncodeScheduler.smallPartitionRowThreshold(8));
        Assert.assertEquals(2_048, ParquetWindowEncodeScheduler.smallPartitionRowThreshold(16));
        Assert.assertEquals(312, ParquetWindowEncodeScheduler.smallPartitionRowThreshold(105));
        Assert.assertEquals(256, ParquetWindowEncodeScheduler.smallPartitionRowThreshold(200));

        // 3. computeActivePartCap across P, W, C, and memory budgets.
        final long estWidePq = CopySimdCsvImporter.estimateStage2PerPartitionBytes(105, 100_000L, 0L, true);
        final long estNarrowPq = CopySimdCsvImporter.estimateStage2PerPartitionBytes(4, 100_000L, 0L, true);
        final long estWideNat = CopySimdCsvImporter.estimateStage2PerPartitionBytes(105, 0L, 0L, false);
        Assert.assertEquals(256L * MIB, estWidePq);
        Assert.assertEquals(16L * MIB, estNarrowPq);
        Assert.assertTrue("wide native per-part estimate must be bounded", estWideNat >= 64L * MIB && estWideNat <= 256L * MIB);

        // Degenerate single partition or single worker -> always 1.
        Assert.assertEquals(1, ParquetWindowEncodeScheduler.computeActivePartCap(1, 14, 105, 16L * GIB, estWidePq));
        Assert.assertEquals(1, ParquetWindowEncodeScheduler.computeActivePartCap(17, 1, 105, 16L * GIB, estWidePq));
        Assert.assertEquals(1, ParquetWindowEncodeScheduler.computeActivePartCap(17, 14, 105, 0L, estWidePq));

        // ClickBench 105 cols on 14 workers with abundant RAM -> 3 active partitions (2..4 band).
        Assert.assertEquals(3, ParquetWindowEncodeScheduler.computeActivePartCap(17, 14, 105, 18L * GIB, estWidePq));
        Assert.assertEquals(2, ParquetWindowEncodeScheduler.computeActivePartCap(17, 8, 105, 4L * GIB, estWidePq));
        Assert.assertEquals(4, ParquetWindowEncodeScheduler.computeActivePartCap(64, 24, 105, 32L * GIB, estWidePq));

        // Narrow 4-col table on 14 workers -> ceil(2*14 / 4) = 7 active partitions (<= min(P, W)).
        Assert.assertEquals(7, ParquetWindowEncodeScheduler.computeActivePartCap(64, 14, 4, 4L * GIB, estNarrowPq));
        Assert.assertEquals(4, ParquetWindowEncodeScheduler.computeActivePartCap(4, 14, 4, 4L * GIB, estNarrowPq));
        Assert.assertEquals(14, ParquetWindowEncodeScheduler.computeActivePartCap(1_000, 14, 1, 4L * GIB, estNarrowPq));

        // Tight 256 MiB RAM -> 30% work budget (~76 MiB) < 256 MiB -> strictly clamped to 1!
        Assert.assertEquals(1, ParquetWindowEncodeScheduler.computeActivePartCap(17, 14, 105, (256L * MIB * 30L) / 100L, estWidePq));

        // 4. computeRamSpillBudgetBytes across 256 MiB, 2 GiB, 8 GiB, and 61 GiB profiles.
        // 256 MiB profile (bounded & unbounded): MUST return 0L so Stage 2 never OOMs!
        Assert.assertEquals(
                0L,
                CopySimdCsvImporter.computeRamSpillBudgetBytes(64L * MIB, 256L * MIB, 0L, 0L, 0L, 4, 105, 100_000L, 0L, true)
        );
        Assert.assertEquals(
                0L,
                CopySimdCsvImporter.computeRamSpillBudgetBytes(64L * MIB, 0L, 0L, 256L * MIB, 0L, 4, 4, 100_000L, 0L, false)
        );
        // Zero / exhausted headroom -> 0L.
        Assert.assertEquals(
                0L,
                CopySimdCsvImporter.computeRamSpillBudgetBytes(64L * MIB, 2L * GIB, 2L * GIB, 0L, 0L, 4, 4, 100_000L, 0L, true)
        );
        Assert.assertEquals(
                0L,
                CopySimdCsvImporter.computeRamSpillBudgetBytes(64L * MIB, 0L, 0L, 0L, 0L, 4, 4, 100_000L, 0L, true)
        );

        // 2 GiB bounded profile (narrow 4 cols, 4 workers, rawSpill = 256 MiB).
        final long budget2G = CopySimdCsvImporter.computeRamSpillBudgetBytes(
                256L * MIB, 2L * GIB, 0L, 0L, 0L, 4, 4, 100_000L, 0L, true
        );
        Assert.assertTrue("2 GiB profile should yield ~1.0..1.4 GiB RAM spill, got " + budget2G, budget2G >= GIB && budget2G <= 1500L * MIB);

        // 8 GiB bounded profile (wide 105 cols, 8 workers, rawSpill = 512 MiB).
        final long budget8G = CopySimdCsvImporter.computeRamSpillBudgetBytes(
                512L * MIB, 8L * GIB, 0L, 0L, 0L, 8, 105, 100_000L, 0L, true
        );
        Assert.assertTrue("8 GiB profile should yield ~4.5..6.0 GiB RAM spill, got " + budget8G, budget8G >= 4500L * MIB && budget8G <= 6L * GIB);

        // 61 GiB ClickBench profile (14 workers, 105 cols, rawSpill = 512 MiB):
        // Bounded (61 GiB rssLimit) and Unbounded (64 GiB phys, 3 GiB JVM -> 61 GiB avail).
        final long budget61GBounded = CopySimdCsvImporter.computeRamSpillBudgetBytes(
                512L * MIB, 61L * GIB, 0L, 0L, 0L, 14, 105, 100_000L, 0L, true
        );
        final long budget61GUnbounded = CopySimdCsvImporter.computeRamSpillBudgetBytes(
                512L * MIB, 0L, 0L, 64L * GIB, 3L * GIB, 14, 105, 100_000L, 0L, true
        );
        Assert.assertTrue(
                "61 GiB bounded profile should leave >= 14 GiB headroom and budget >= 38 GiB, got " + (budget61GBounded / MIB) + " MiB",
                budget61GBounded >= 38L * GIB && (61L * GIB - budget61GBounded) >= 14L * GIB
        );
        Assert.assertTrue(
                "61 GiB unbounded profile should leave >= 16 GiB headroom and budget >= 38 GiB, got " + (budget61GUnbounded / MIB) + " MiB",
                budget61GUnbounded >= 38L * GIB && (61L * GIB - budget61GUnbounded) >= 16L * GIB
        );

        // 5. Overflow-safety edge cases (B1): Long.MAX_VALUE budgets/RSS, negative rssUsed, Integer.MAX_VALUE workers.
        final long budgetMaxRss = CopySimdCsvImporter.computeRamSpillBudgetBytes(
                512L * MIB, Long.MAX_VALUE, 0L, 0L, 0L, 14, 105, 100_000L, 0L, true
        );
        Assert.assertTrue("Long.MAX_VALUE rssLimit must stay positive without overflow, got " + budgetMaxRss, budgetMaxRss > 0L);
        Assert.assertEquals(
                0L,
                CopySimdCsvImporter.computeRamSpillBudgetBytes(
                        Long.MAX_VALUE, 64L * GIB, 0L, 0L, 0L, 8, 105, 100_000L, 0L, true
                )
        );
        Assert.assertEquals(
                budget61GBounded,
                CopySimdCsvImporter.computeRamSpillBudgetBytes(
                        512L * MIB, 61L * GIB, -128L * MIB, 0L, 0L, 14, 105, 100_000L, 0L, true
                )
        );
        final long budgetNegRssMaxLimit = CopySimdCsvImporter.computeRamSpillBudgetBytes(
                512L * MIB, Long.MAX_VALUE, -1L, 0L, 0L, 14, 105, 100_000L, 0L, true
        );
        Assert.assertEquals(budgetMaxRss, budgetNegRssMaxLimit);
        Assert.assertTrue(
                "Integer.MAX_VALUE workers must not overflow computeActivePartCap",
                ParquetWindowEncodeScheduler.computeActivePartCap(100, Integer.MAX_VALUE, 4, 64L * GIB, estNarrowPq) >= 1
        );
        Assert.assertTrue(
                "Integer.MAX_VALUE workers must not overflow computeRamSpillBudgetBytes",
                CopySimdCsvImporter.computeRamSpillBudgetBytes(
                        512L * MIB, Long.MAX_VALUE, 0L, 0L, 0L, Integer.MAX_VALUE, 4, 100_000L, 0L, true
                ) >= 0L
        );

        // 6. FlatSlot.publishPhase runtime validation (B3): must throw CairoException under both -ea and -da.
        final ParquetWindowEncodeScheduler.FlatSlot invalidSlot = new ParquetWindowEncodeScheduler.FlatSlot();
        for (int badCount : new int[]{0, -1, Integer.MIN_VALUE}) {
            try {
                invalidSlot.publishPhase(1, badCount);
                Assert.fail("expected CairoException for publishPhase taskCount=" + badCount);
            } catch (CairoException expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "taskCount > 0");
            }
        }

        // 7. Flat scheduler abort check (B2): when cancelFlagAddr is tripped on a non-caller worker
        //    without throwing from the runner, runFlatPartitionScheduler MUST throw CairoException
        //    (never silently return success) and clean up all allocated slots.
        final long cancelFlagAddr = Unsafe.malloc(1L, MemoryTag.NATIVE_PARALLEL_IMPORT);
        try {
            Unsafe.getUnsafe().putByteVolatile(null, cancelFlagAddr, (byte) 1);
            final AtomicInteger cleanedSlots = new AtomicInteger(0);
            final AtomicInteger openedParts = new AtomicInteger(0);
            final BulkParallelRunner nonCallerRunner = new BulkParallelRunner() {
                @Override
                public int getMaxWorkers() {
                    return 2;
                }

                @Override
                public void run(
                        int itemCount,
                        int maxWorkers,
                        IndexedWork work,
                        ExecutionCircuitBreaker breaker,
                        long cancelAddr
                ) {
                    // Run workerSlot=0 on a separate non-caller thread so workerLoop observes
                    // cancelFlagAddr != 0, sets isAborted=true, and breaks cleanly without throwing.
                    final Thread worker = new Thread(() -> work.run(0));
                    worker.start();
                    try {
                        worker.join();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                }
            };
            try {
                ParquetWindowEncodeScheduler.runFlatPartitionScheduler(
                        2,
                        new long[]{10_000L, 10_000L},
                        new long[]{4L * MIB, 4L * MIB},
                        4,
                        Long.MAX_VALUE,
                        Long.MAX_VALUE,
                        nonCallerRunner,
                        2,
                        null,
                        cancelFlagAddr,
                        new ParquetWindowEncodeScheduler.FlatPartitionDriver<ParquetWindowEncodeScheduler.FlatSlot, Object>() {
                            @Override
                            public void cleanupSlot(ParquetWindowEncodeScheduler.FlatSlot slot) {
                                cleanedSlots.incrementAndGet();
                            }

                            @Override
                            public void closeWorkerLocal(Object workerLocal) {
                            }

                            @Override
                            public ParquetWindowEncodeScheduler.FlatSlot createSlot(int slotIdx, int activePartCap, int workerCount) {
                                return new ParquetWindowEncodeScheduler.FlatSlot();
                            }

                            @Override
                            public Object createWorkerLocal(int workerSlot) {
                                return null;
                            }

                            @Override
                            public boolean onPhaseComplete(
                                    ParquetWindowEncodeScheduler.FlatSlot slot,
                                    int completedPhase,
                                    Object workerLocal,
                                    ExecutionCircuitBreaker workerBreaker
                            ) {
                                return false;
                            }

                            @Override
                            public boolean openPartitionInSlot(
                                    ParquetWindowEncodeScheduler.FlatSlot slot,
                                    int partIdx,
                                    Object workerLocal,
                                    ExecutionCircuitBreaker workerBreaker
                            ) {
                                openedParts.incrementAndGet();
                                return false;
                            }

                            @Override
                            public void runSmallPartitionInline(
                                    int partIdx,
                                    Object workerLocal,
                                    ExecutionCircuitBreaker workerBreaker
                            ) {
                            }

                            @Override
                            public void runTask(
                                    ParquetWindowEncodeScheduler.FlatSlot slot,
                                    int phase,
                                    int taskIdx,
                                    Object workerLocal,
                                    ExecutionCircuitBreaker workerBreaker
                            ) {
                            }
                        }
                );
                Assert.fail("expected runFlatPartitionScheduler to throw CairoException when aborted via cancelFlagAddr");
            } catch (CairoException expected) {
                Assert.assertTrue("expected queryCancelled exception", expected.isCancellation());
            }
            Assert.assertEquals("aborted scheduler must not open partitions", 0, openedParts.get());
            Assert.assertEquals("aborted scheduler must clean up all slots in finally", 1, cleanedSlots.get());
        } finally {
            Unsafe.free(cancelFlagAddr, 1L, MemoryTag.NATIVE_PARALLEL_IMPORT);
        }
    }

    @Test
    public void testTightRssLimitEndToEndSafeFallbackAndZeroLeak() throws Exception {
        final File dir = temp.newFolder("stage2_tight_rss_" + System.nanoTime());
        final File csv = new File(dir, "tight_rss.csv");
        writeSkewedMultiPartitionCsv(csv, 8, 8_000, 3);

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                execute(createPlainSchemaDdl("tight_ref", "BYPASS WAL"));
                execute(createPlainSchemaDdl("tight_pq", "FORMAT PARQUET WAL"));
                execute(createPlainSchemaDdl("tight_nat", "BYPASS WAL"));

                CopySimdCsvImporter.setEnabledForTesting(false);
                try {
                    runCopy("COPY tight_ref FROM 'tight_rss.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 2);
                } finally {
                    CopySimdCsvImporter.setEnabledForTesting(true);
                }

                // Set a tight RSS limit (~48 MiB above current RSS) so computeRamSpillBudgetBytes == 0
                // and computeActivePartCap clamps safely to 1, ensuring zero Stage-2 OOM!
                final long tightLimit = Unsafe.getRssMemUsed() + 48L * MIB;
                Unsafe.setRssMemLimit(tightLimit);
                try {
                    runWithCopyWorkerPool(4, () -> {
                        runCopy("COPY tight_pq FROM 'tight_rss.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                        runCopy("COPY tight_nat FROM 'tight_rss.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                    });
                } finally {
                    Unsafe.setRssMemLimit(0L);
                }

                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARALLEL_IMPORT));
                verifyTableAgainstRef("tight_ref", "tight_pq", 8_000, 8, true, false);
                verifyTableAgainstRef("tight_ref", "tight_nat", 8_000, 8, false, false);
            });
        } finally {
            Unsafe.setRssMemLimit(0L);
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testWideSchema105ColumnsParquetAndNativeRamSpillAndInRam() throws Exception {
        final int totalCols = 105;
        final int rowCount = 4_800;
        final int numParts = 17; // 3 heavy + 14 tiny tail partitions on a 105-column wide table!
        final File dir = temp.newFolder("stage2_wide105_" + System.nanoTime());
        final File csv = new File(dir, "wide105.csv");
        writeWide105Csv(csv, numParts, rowCount);

        final String ddlBody = buildWide105DdlBody(totalCols);
        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE w105_ref (" + ddlBody + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE w105_pq_inram (" + ddlBody + ") TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                execute("CREATE TABLE w105_nat_inram (" + ddlBody + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE w105_pq_ramsp (" + ddlBody + ") TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                execute("CREATE TABLE w105_nat_ramsp (" + ddlBody + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

                CopySimdCsvImporter.setEnabledForTesting(false);
                try {
                    runCopy("COPY w105_ref FROM 'wide105.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 4);
                } finally {
                    CopySimdCsvImporter.setEnabledForTesting(true);
                }

                runWithCopyWorkerPool(8, () -> {
                    runCopy("COPY w105_pq_inram FROM 'wide105.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 8);
                    runCopy("COPY w105_nat_inram FROM 'wide105.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 8);

                    CopySimdCsvImporter.setForceRustFileStreamForTesting(true);
                    CopySimdCsvImporter.setSpillBudgetBytesForTesting(512L * 1024L);
                    CopySimdCsvImporter.setRamSpillBudgetBytesForTesting(128L * MIB);
                    try {
                        final long spillsBefore = CopySimdCsvImporter.getSpilledCopyCountForTesting();
                        runCopy("COPY w105_pq_ramsp FROM 'wide105.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 8);
                        runCopy("COPY w105_nat_ramsp FROM 'wide105.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT", 8);
                        Assert.assertEquals(spillsBefore + 2L, CopySimdCsvImporter.getSpilledCopyCountForTesting());
                    } finally {
                        CopySimdCsvImporter.setSpillBudgetBytesForTesting(-1L);
                        CopySimdCsvImporter.setRamSpillBudgetBytesForTesting(-1L);
                        CopySimdCsvImporter.setForceRustFileStreamForTesting(false);
                    }
                });

                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARALLEL_IMPORT));
                final String checkSqlFmt = "SELECT count(), sum(id), sum(i0), sum(l0), round(sum(d0), 2), count_distinct(sym0), count_distinct(vc0), count_distinct(st0), sum(i100) FROM %s";
                final String perDayFmt = "SELECT timestamp_floor('d', ts) AS d, count(), sum(id) FROM %s GROUP BY d ORDER BY d";
                for (String tbl : new String[]{"w105_pq_inram", "w105_nat_inram", "w105_pq_ramsp", "w105_nat_ramsp"}) {
                    assertAscendingTimestamps(tbl, rowCount);
                    assertQueryEnginesParity(String.format(checkSqlFmt, "w105_ref"), String.format(checkSqlFmt, tbl));
                    assertQueryEnginesParity(String.format(perDayFmt, "w105_ref"), String.format(perDayFmt, tbl));
                    assertQueryEnginesParity(
                            "SELECT id, ts, sym0, vc0 FROM w105_ref WHERE sym0 = 'S3' ORDER BY id LIMIT 50",
                            "SELECT id, ts, sym0, vc0 FROM " + tbl + " WHERE sym0 = 'S3' ORDER BY id LIMIT 50"
                    );
                    if (tbl.contains("_pq_")) {
                        assertNoDirectStagingDirs(tbl);
                    }
                }
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    private static String buildWide105DdlBody(int totalCols) {
        final StringBuilder sb = new StringBuilder();
        sb.append("id INT, ts TIMESTAMP, sym0 SYMBOL INDEX, vc0 VARCHAR, st0 STRING, i0 INT, l0 LONG, d0 DOUBLE");
        // Remaining 97 columns -> total 105 columns (last int column named i100 for checksum).
        for (int c = 8; c < totalCols; c++) {
            sb.append(", ");
            if (c == totalCols - 1) {
                sb.append("i100 INT");
            } else {
                switch (c % 5) {
                    case 0 -> sb.append("ic_").append(c).append(" INT");
                    case 1 -> sb.append("lc_").append(c).append(" LONG");
                    case 2 -> sb.append("dc_").append(c).append(" DOUBLE");
                    case 3 -> sb.append("vc_").append(c).append(" VARCHAR");
                    default -> sb.append("sc_").append(c).append(" SYMBOL");
                }
            }
        }
        return sb.toString();
    }

    private static String createIndexedSchemaDdl(String tableName, String tail) {
        return "CREATE TABLE " + tableName + " ("
                + "id INT, ts TIMESTAMP, "
                + "sym_bmp SYMBOL INDEX, "
                + "sym_ef SYMBOL INDEX TYPE POSTING_EF INCLUDE (ts, id, vc, val), "
                + "vc VARCHAR, st STRING, val DOUBLE"
                + ") TIMESTAMP(ts) PARTITION BY DAY " + tail;
    }

    private static String createPlainSchemaDdl(String tableName, String tail) {
        return "CREATE TABLE " + tableName + " ("
                + "id INT, ts TIMESTAMP, sym_bmp SYMBOL, sym_ef SYMBOL, vc VARCHAR, st STRING, val DOUBLE"
                + ") TIMESTAMP(ts) PARTITION BY DAY " + tail;
    }

    private static String formatDayDate(int dayOffset) {
        // Spread monotonically across 2024-01-01 .. 2024-04-30 (supports up to 120 partitions cleanly).
        final int[] monthDays = {31, 29, 31, 30, 31, 30};
        int rem = dayOffset;
        int month = 1;
        while (rem >= monthDays[month - 1]) {
            rem -= monthDays[month - 1];
            month++;
        }
        return String.format("2024-%02d-%02d", month, rem + 1);
    }

    private static void writeSkewedMultiPartitionCsv(
            File csvFile,
            int numParts,
            int totalRows,
            int heavyParts
    ) throws Exception {
        final int actualHeavy = Math.min(numParts, Math.max(1, heavyParts));
        final int tinyParts = numParts - actualHeavy;
        final int rowsPerTiny = tinyParts > 0 ? Math.min(80, Math.max(10, (totalRows / 10) / tinyParts)) : 0;
        final int totalTinyRows = tinyParts * rowsPerTiny;
        final int totalHeavyRows = totalRows - totalTinyRows;
        Assert.assertTrue(totalHeavyRows > 0);

        try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(csvFile), StandardCharsets.UTF_8))) {
            bw.write("id,ts,sym_bmp,sym_ef,vc,st,val\n");
            // Interleave rows across heavy & tiny partitions in scrambled descending timestamp order!
            int rowId = 0;
            for (int r = 0; r < totalHeavyRows; r++) {
                // Deliberately skew heavy partitions (partition 0 gets ~45%, partition 1 gets ~25%, etc.).
                final int p;
                if (actualHeavy == 1) {
                    p = 0;
                } else {
                    final int bucket = r % 20;
                    if (bucket < 9) {
                        p = 0;
                    } else if (bucket < 14) {
                        p = 1;
                    } else {
                        p = 2 + ((r / 20) % (actualHeavy - 2 == 0 ? 1 : actualHeavy - 2));
                    }
                }
                final int partIdx = Math.min(p, actualHeavy - 1);
                writeSkewRow(bw, rowId++, partIdx, totalRows - rowId);
            }
            for (int t = 0; t < tinyParts; t++) {
                final int partIdx = actualHeavy + t;
                for (int r = 0; r < rowsPerTiny; r++) {
                    writeSkewRow(bw, rowId++, partIdx, rowsPerTiny - r);
                }
            }
            Assert.assertEquals(totalRows, rowId);
        }
    }

    private static void writeSkewRow(BufferedWriter bw, int id, int partIdx, int descOrder) throws Exception {
        final String dateStr = formatDayDate(partIdx);
        // Deliberate duplicate timestamp ties every 4 rows + unsorted order.
        final int sec = Math.abs((descOrder / 4) * 3) % 86_400;
        final int hh = sec / 3600;
        final int mm = (sec % 3600) / 60;
        final int ss = sec % 60;
        bw.write(Integer.toString(id));
        bw.write(',');
        bw.write(dateStr);
        bw.write(String.format("T%02d:%02d:%02d.000000Z,", hh, mm, ss));
        bw.write(id % 17 == 0 ? "," : "B" + ((id * 7) % 13) + ",");
        bw.write(id % 19 == 0 ? "," : "E" + ((id * 11) % 11) + ",");
        if (id % 23 == 0) {
            bw.write(',');
        } else if (id % 37 == 0) {
            bw.write("\"multi\nline_utf8_🚀_");
            bw.write(Integer.toString(id));
            bw.write("\",");
        } else if (id % 3 == 0) {
            bw.write("in_");
            bw.write(Integer.toString(id % 97));
            bw.write(',');
        } else {
            bw.write("out_of_line_vc_payload_");
            bw.write(Integer.toString(id));
            bw.write("_p");
            bw.write(Integer.toString(partIdx));
            bw.write(',');
        }
        bw.write(id % 29 == 0 ? "," : "str_" + id + ",");
        bw.write(Double.toString(id * 0.25));
        bw.write('\n');
    }

    private static void writeWide105Csv(File csvFile, int numParts, int totalRows) throws Exception {
        final int totalCols = 105;
        final int heavyParts = 3;
        final int tinyParts = numParts - heavyParts;
        final int rowsPerTiny = 30;
        final int heavyRows = totalRows - tinyParts * rowsPerTiny;

        try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(csvFile), StandardCharsets.UTF_8))) {
            bw.write("id,ts,sym0,vc0,st0,i0,l0,d0");
            for (int c = 8; c < totalCols; c++) {
                bw.write(',');
                if (c == totalCols - 1) {
                    bw.write("i100");
                } else {
                    switch (c % 5) {
                        case 0 -> bw.write("ic_" + c);
                        case 1 -> bw.write("lc_" + c);
                        case 2 -> bw.write("dc_" + c);
                        case 3 -> bw.write("vc_" + c);
                        default -> bw.write("sc_" + c);
                    }
                }
            }
            bw.write('\n');

            int rowId = 0;
            for (int r = 0; r < totalRows; r++) {
                final int partIdx = r < heavyRows
                        ? (r % 10 < 5 ? 0 : (r % 10 < 8 ? 1 : 2))
                        : (heavyParts + (r - heavyRows) / rowsPerTiny);
                final int sec = ((totalRows - r) * 5) % 86_400;
                bw.write(Integer.toString(rowId));
                bw.write(',');
                bw.write(formatDayDate(partIdx));
                bw.write(String.format("T%02d:%02d:%02d.000000Z,", sec / 3600, (sec % 3600) / 60, sec % 60));
                bw.write(rowId % 13 == 0 ? "," : "S" + (rowId % 11) + ",");
                bw.write(rowId % 17 == 0 ? "," : "wide_vc_payload_utf8_🚀_" + rowId + ",");
                bw.write(rowId % 19 == 0 ? "," : "wide_st_" + rowId + ",");
                bw.write(Integer.toString(rowId * 3));
                bw.write(',');
                bw.write(Long.toString((long) rowId * 100L));
                bw.write(',');
                bw.write(Double.toString(rowId * 0.5));
                for (int c = 8; c < totalCols; c++) {
                    bw.write(',');
                    if (c == totalCols - 1) {
                        bw.write(Integer.toString(rowId + c));
                    } else {
                        switch (c % 5) {
                            case 0 -> bw.write(Integer.toString((rowId + c) % 10_000));
                            case 1 -> bw.write(Long.toString((long) (rowId + c) * 7L));
                            case 2 -> bw.write(Double.toString((rowId % 100) * 0.25 + c));
                            case 3 -> bw.write((rowId + c) % 11 == 0 ? "" : "v" + c + "_" + (rowId % 251));
                            default -> bw.write((rowId + c) % 9 == 0 ? "" : "k" + ((rowId + c) % 17));
                        }
                    }
                }
                bw.write('\n');
                rowId++;
            }
        }
    }

    private void assertAscendingTimestamps(String tableName, long expectedRows) throws Exception {
        long prevTs = Long.MIN_VALUE;
        long count = 0L;
        try (RecordCursorFactory factory = select("SELECT ts FROM " + tableName);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final Record rec = cursor.getRecord();
            while (cursor.hasNext()) {
                final long ts = rec.getTimestamp(0);
                Assert.assertTrue(
                        "non-monotonic designated timestamp in " + tableName + " at row " + count
                                + ": prev=" + prevTs + ", cur=" + ts,
                        ts >= prevTs
                );
                prevTs = ts;
                count++;
            }
        }
        Assert.assertEquals("row count mismatch for " + tableName, expectedRows, count);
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

    private void assertQueryEnginesParity(String refSql, String actualSql) throws Exception {
        for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(qe);
            try {
                assertSqlCursors(refSql, actualSql);
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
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
        final TestWorkerPool pool = new TestWorkerPool("simd-stage2-" + workers + "w", workers, Metrics.DISABLED, WorkerPoolMode.LEGACY);
        CopyImportJob.assignToPool(engine.getMessageBus(), pool);
        pool.start(LOG);
        try {
            action.run();
        } finally {
            pool.halt();
        }
    }

    private void verifyTableAgainstRef(
            String refTable,
            String actualTable,
            long expectedRows,
            int expectedPartitions,
            boolean isParquet,
            boolean isIndexed
    ) throws Exception {
        assertAscendingTimestamps(actualTable, expectedRows);
        if (isParquet) {
            assertQuery("SELECT count(), sum(isParquet::INT) FROM table_partitions('" + actualTable + "')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tsum\n" + expectedPartitions + "\t" + expectedPartitions + "\n");
            assertNoDirectStagingDirs(actualTable);
        } else {
            assertQuery("SELECT count() FROM table_partitions('" + actualTable + "')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n" + expectedPartitions + "\n");
        }

        assertQueryEnginesParity(
                "SELECT count(), sum(id), round(sum(val), 2), count_distinct(sym_bmp), count_distinct(sym_ef), count_distinct(vc), count_distinct(st) FROM " + refTable,
                "SELECT count(), sum(id), round(sum(val), 2), count_distinct(sym_bmp), count_distinct(sym_ef), count_distinct(vc), count_distinct(st) FROM " + actualTable
        );
        assertQueryEnginesParity(
                "SELECT timestamp_floor('d', ts) AS d, count(), min(id), max(id), sum(id) FROM " + refTable + " GROUP BY d ORDER BY d",
                "SELECT timestamp_floor('d', ts) AS d, count(), min(id), max(id), sum(id) FROM " + actualTable + " GROUP BY d ORDER BY d"
        );
        if (isIndexed) {
            assertQueryEnginesParity(
                    "SELECT id, ts, sym_bmp, val FROM " + refTable + " WHERE sym_bmp = 'B3' ORDER BY id",
                    "SELECT id, ts, sym_bmp, val FROM " + actualTable + " WHERE sym_bmp = 'B3' ORDER BY id"
            );
            assertQueryEnginesParity(
                    "SELECT ts, id, vc, val FROM " + refTable + " WHERE sym_ef = 'E2' ORDER BY id",
                    "SELECT ts, id, vc, val FROM " + actualTable + " WHERE sym_ef = 'E2' ORDER BY id"
            );
            assertQueryEnginesParity(
                    "SELECT ts, id, vc, val FROM " + refTable + " WHERE sym_ef IS NULL ORDER BY id",
                    "SELECT ts, id, vc, val FROM " + actualTable + " WHERE sym_ef IS NULL ORDER BY id"
            );
        }
    }
}
