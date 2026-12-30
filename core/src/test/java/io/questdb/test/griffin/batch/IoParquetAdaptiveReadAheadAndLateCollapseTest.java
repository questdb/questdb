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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.scan.AbstractTableScan;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTracker;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import io.questdb.test.tools.TripAtCheckCircuitBreaker;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Tests for {@code IoParquetScan}'s bounded multi-slot async RG read-ahead (unfiltered & filtered)
 * and adaptive late materialization collapse when two-phase late reads touch >80% of late column bytes.
 */
public class IoParquetAdaptiveReadAheadAndLateCollapseTest extends AbstractCairoTest {
    private static final String[] ALL_MODES = {"mmap", "io", "direct_io"};
    private static final String[] EXPLICIT_MODES = {"io", "direct_io"};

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
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, "true");
        sqlExecutionContext.setQueryEngine(configuration.getSqlQueryEngine());
        super.tearDown();
    }

    @Test
    public void testAdaptiveLateCollapseScatteredVsSelectiveBranches() throws Exception {
        assertMemoryLeak(() -> {
            // 32 row groups x 8,192 rows = 262,144 rows with small 8 KB pages so each RG has many pages.
            // Layout mirrors TPC-H Q06: filter cols (k1, k2, k3) flanking an adjacent late payload col (price).
            execute("""
                    CREATE TABLE late_collapse_src AS (
                        SELECT
                            '2024-01-01T00:00:00'::TIMESTAMP + x * 1_000L ts,
                            ((x - 1) / 8_192)::INT rg_id,
                            (x % 100)::INT k1,
                            ((x % 4_096) * 0.25)::DOUBLE price,
                            ((x % 50) * 0.125)::DOUBLE k2,
                            (x % 40)::INT k3,
                            'wide_late_text_payload_column_for_selective_skipping_verification_' || (x % 10_000) wide_text
                        FROM long_sequence(262_144)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            final String file = "late_collapse_32rg.parquet";
            exportTableToParquet("late_collapse_src", file, 8_192, 8_192, ParquetCompression.COMPRESSION_UNCOMPRESSED);

            // Branch A: Scattered ~2% selectivity (k1 = 7 OR k1 = 53 -> 2% scattered evenly across EVERY page of all 32 RGs).
            // Late column `price` ends up reading ~100% of its pages -> adaptive collapse MUST fire after ~8 RGs!
            final String scatteredSql = "SELECT sum(price * k2) s, count(*) c FROM read_parquet('" + file + "') "
                    + "WHERE k1 IN (7, 53) AND k3 < 35";

            // Branch B: Selective / clustered hits (only rg_id % 8 == 0 matches, and inside those RGs k1 == 7 -> 0 hits in 7/8 RGs!).
            // Late column `wide_text` is skipped across 7/8 of RGs -> late-read reads <= 20% of late bytes -> MUST STAY TWO-PHASE!
            final String selectiveSql = "SELECT sum(length(wide_text)) s, count(*) c FROM read_parquet('" + file + "') "
                    + "WHERE (rg_id % 8) = 0 AND k1 = 7 AND k3 < 35";

            final StringSink scatteredExpected = new StringSink();
            final StringSink selectiveExpected = new StringSink();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            printSql(scatteredSql, scatteredExpected);
            printSql(selectiveSql, selectiveExpected);

            for (String mode : EXPLICIT_MODES) {
                final ScanReadMode readMode = "direct_io".equals(mode) ? ScanReadMode.DIRECT_IO : ScanReadMode.IO;
                final AtomicInteger preadCount = new AtomicInteger();
                final ConcurrentHashMap<Long, Boolean> parquetFds = new ConcurrentHashMap<>();
                final FilesFacade countingFf = new TestFilesFacadeImpl() {
                    @Override
                    public boolean close(long fd) {
                        parquetFds.remove(fd);
                        return super.close(fd);
                    }

                    @Override
                    public long openRODirect(LPSZ name) {
                        final long fd = super.openRODirect(name);
                        if (fd >= 0 && Utf8s.endsWithAscii(name, file)) {
                            parquetFds.put(fd, Boolean.TRUE);
                        }
                        return fd;
                    }

                    @Override
                    public long openRONoCache(LPSZ name) {
                        final long fd = super.openRONoCache(name);
                        if (fd >= 0 && Utf8s.endsWithAscii(name, file)) {
                            parquetFds.put(fd, Boolean.TRUE);
                        }
                        return fd;
                    }

                    @Override
                    public long read(long fd, long buf, long len, long offset) {
                        if (parquetFds.containsKey(fd)) {
                            preadCount.incrementAndGet();
                        }
                        return super.read(fd, buf, len, offset);
                    }
                };

                final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public ScanReadMode getBatchReadMode() {
                        return readMode;
                    }

                    @Override
                    public int getBatchReadWorkerCount() {
                        return 2;
                    }

                    @Override
                    public FilesFacade getFilesFacade() {
                        return countingFf;
                    }

                    @Override
                    public CharSequence getSqlCopyInputRoot() {
                        return root;
                    }

                    @Override
                    public ScanReadMode resolveBatchReadMode() {
                        return readMode;
                    }
                };

                try (
                        CairoEngine eng = new CairoEngine(cfg);
                        SqlCompiler compiler = eng.getSqlCompiler();
                        SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(eng, 2)
                ) {
                    ctx.setQueryEngine(QueryEngine.BATCH);

                    // 1. Scattered query: must match LEGACY, collapse late-read (bounded LATE_WINDOWS < 24 out of 32 RGs),
                    // and reuse compiled factory cleanly across two executions (rewind/reset collapse state).
                    AbstractTableScan.resetGlobalIoRowGroupPrefetches();
                    try (RecordCursorFactory factory = compiler.compile(scatteredSql, ctx).getRecordCursorFactory()) {
                        final PlanAnalysis ev1 = runAndAssertCursor(factory, ctx, scatteredExpected);
                        final long lateWindows1 = ev1.getMetric(PlanAnalysis.Metric.LATE_WINDOWS);
                        Assert.assertTrue(
                                "scattered filter in " + mode + " should collapse late-read after initial sample instead of running across all 32 RGs [lateWindows=" + lateWindows1 + ']',
                                lateWindows1 < 24
                        );
                        Assert.assertTrue(
                                "filtered query in " + mode + " must perform async cross-RG prefetches",
                                AbstractTableScan.getGlobalIoRowGroupPrefetches() > 0
                        );

                        // Second execution on the SAME factory must produce identical results and zero leaks.
                        runAndAssertCursor(factory, ctx, scatteredExpected);
                    }

                    // 2. Selective query: must match LEGACY AND keep two-phase late materialization active (skipping wide_text in 7/8 RGs)!
                    final PlanAnalysis fullWideEv = runWithMetrics(
                            compiler,
                            ctx,
                            "SELECT sum(length(wide_text)) s FROM read_parquet('" + file + "')"
                    );
                    final PlanAnalysis selectiveEv;
                    try (RecordCursorFactory factory = compiler.compile(selectiveSql, ctx).getRecordCursorFactory()) {
                        selectiveEv = runAndAssertCursor(factory, ctx, selectiveExpected);
                    }
                    final long selectiveReadBytes = selectiveEv.getMetric(PlanAnalysis.Metric.READ_BYTES);
                    final long fullWideReadBytes = fullWideEv.getMetric(PlanAnalysis.Metric.READ_BYTES);
                    Assert.assertTrue(
                            "selective filter in " + mode + " must stay in two-phase late-read and skip most wide_text bytes "
                                    + "[selectiveRead=" + selectiveReadBytes + ", fullWideRead=" + fullWideReadBytes + ']',
                            selectiveReadBytes < fullWideReadBytes / 2
                    );
                }
            }
        });
    }

    @Test
    public void testMultiRgPrefetchOnNarrowWideFilteredAndBriefLimit() throws Exception {
        assertMemoryLeak(() -> {
            // 40 narrow RGs (2,000 rows each = 80,000 rows; ~8 KB per INT column chunk -> easily fits 16-slot ring!)
            execute("""
                    CREATE TABLE narrow_40rg AS (
                        SELECT
                            '2024-02-01T00:00:00'::TIMESTAMP + x * 1_000L ts,
                            x::INT a,
                            (x % 100)::INT b,
                            (x * 3L) c
                        FROM long_sequence(80_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            final String narrowFile = "narrow_40rg.parquet";
            exportTableToParquet("narrow_40rg", narrowFile, 2_000, 4_096, ParquetCompression.COMPRESSION_UNCOMPRESSED);

            final String unfilteredSql = "SELECT sum(a), sum(c) FROM read_parquet('" + narrowFile + "')";
            final String filteredSql = "SELECT sum(a), sum(c) FROM read_parquet('" + narrowFile + "') WHERE b < 50";
            final String prunedFilteredSql = "SELECT sum(a), sum(c) FROM read_parquet('" + narrowFile + "') WHERE a > 40_000 AND b < 50";
            final String limitSql = "SELECT a, c FROM read_parquet('" + narrowFile + "') LIMIT 5";

            for (String mode : ALL_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);

                // 1. Unfiltered narrow scan (including default mmap mode): must trigger multi-RG prefetches and match LEGACY.
                AbstractTableScan.resetGlobalIoRowGroupPrefetches();
                assertBatchMatchesLegacy(unfilteredSql);
                Assert.assertTrue(
                        "unfiltered narrow scan in " + mode + " should prefetch upcoming RGs",
                        AbstractTableScan.getGlobalIoRowGroupPrefetches() > 0
                );

                // 2. Filtered narrow scan (no RG pruned): unblocked filtered prefetch must fire and match LEGACY.
                AbstractTableScan.resetGlobalIoRowGroupPrefetches();
                assertBatchMatchesLegacy(filteredSql);
                Assert.assertTrue(
                        "filtered narrow scan in " + mode + " should prefetch upcoming RGs",
                        AbstractTableScan.getGlobalIoRowGroupPrefetches() > 0
                );

                // 3. Filtered scan where half the RGs are pruned by min/max stats: must skip pruned RGs cleanly.
                AbstractTableScan.resetGlobalIoRowGroupPrefetches();
                assertBatchMatchesLegacy(prunedFilteredSql);

                // 4. Brief LIMIT 5: must NOT over-prefetch!
                AbstractTableScan.resetGlobalIoRowGroupPrefetches();
                assertBatchMatchesLegacy(limitSql);
                Assert.assertEquals(
                        "brief LIMIT 5 in " + mode + " must not over-prefetch RGs",
                        0L,
                        AbstractTableScan.getGlobalIoRowGroupPrefetches()
                );
            }
        });
    }

    @Test
    public void testMultiRgPrefetchEarlyExitOomAndCancellationZeroLeaks() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE cancel_30rg AS (
                        SELECT
                            '2024-03-01T00:00:00'::TIMESTAMP + x * 1_000L ts,
                            x::INT a,
                            (x % 50)::INT b,
                            (x * 2.5)::DOUBLE d
                        FROM long_sequence(60_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            final String file = "cancel_30rg.parquet";
            exportTableToParquet("cancel_30rg", file, 2_000, 4_096, ParquetCompression.COMPRESSION_UNCOMPRESSED);

            final String filteredScanSql = "SELECT a, d FROM read_parquet('" + file + "') WHERE b < 40";
            final String filteredAggSql = "SELECT sum(d), count(*) FROM read_parquet('" + file + "') WHERE b IN (3, 17, 31)";

            for (String mode : EXPLICIT_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);

                // 1. Early cursor close after 1 row while multi-RG prefetches may be queued -> zero leaks!
                try (RecordCursorFactory factory = select(filteredScanSql);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                }
                assertZeroTrackedMemory(sqlExecutionContext);

                // 2. Cancellation mid-scan via TripAtCheckCircuitBreaker -> zero leaks!
                for (int tripAt : new int[]{1, 5, 15}) {
                    final TripAtCheckCircuitBreaker cb = new TripAtCheckCircuitBreaker(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, tripAt);
                    try (SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 2)) {
                        cancelCtx.with(sqlExecutionContext.getSecurityContext(), null, null, -1, cb);
                        cancelCtx.setQueryEngine(QueryEngine.BATCH);
                        try (SqlCompiler compiler = engine.getSqlCompiler();
                             RecordCursorFactory factory = compiler.compile(filteredAggSql, cancelCtx).getRecordCursorFactory();
                             RecordCursor cursor = factory.getCursor(cancelCtx)) {
                            while (cursor.hasNext()) {
                                // drain
                            }
                        } catch (CairoException e) {
                            Assert.assertTrue("expected interruption, got: " + e.getMessage(), e.isInterruption());
                        }
                        assertZeroTrackedMemory(cancelCtx);
                    }
                }

                // 3. Tight per-query MemoryTracker limit -> fails cleanly or succeeds without leaking!
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128L << 10);
                try (RecordCursorFactory factory = select(filteredAggSql);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // drain
                    }
                } catch (CairoException e) {
                    Assert.assertTrue("expected OOM, got: " + e.getMessage(), e.isOutOfMemory());
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                assertZeroTrackedMemory(sqlExecutionContext);

                // 4. Subsequent clean execution matches LEGACY!
                assertBatchMatchesLegacy(filteredAggSql);
            }
        });
    }

    @Test
    public void testReadFailureDuringPrefetchAndLateCollapseZeroLeaks() throws Exception {
        final AtomicBoolean failNextRead = new AtomicBoolean();
        final String file = "fault_prefetch_24rg.parquet";
        final ConcurrentHashMap<Long, Boolean> targetFds = new ConcurrentHashMap<>();
        final AtomicInteger readCalls = new AtomicInteger();

        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE fault_src AS (
                        SELECT
                            '2024-05-01T00:00:00'::TIMESTAMP + x * 1_000L ts,
                            x::INT a,
                            (x % 50)::INT b,
                            (x * 1.5)::DOUBLE d
                        FROM long_sequence(48_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            exportTableToParquet("fault_src", file, 2_000, 4_096, ParquetCompression.COMPRESSION_UNCOMPRESSED);

            final FilesFacade faultFf = new TestFilesFacadeImpl() {
                @Override
                public boolean close(long fd) {
                    targetFds.remove(fd);
                    return super.close(fd);
                }

                @Override
                public long openRONoCache(LPSZ name) {
                    final long fd = super.openRONoCache(name);
                    if (fd >= 0 && Utf8s.endsWithAscii(name, file)) {
                        targetFds.put(fd, Boolean.TRUE);
                    }
                    return fd;
                }

                @Override
                public long read(long fd, long buf, long len, long offset) {
                    if (targetFds.containsKey(fd) && readCalls.incrementAndGet() > 3 && failNextRead.compareAndSet(true, false)) {
                        return -1;
                    }
                    return super.read(fd, buf, len, offset);
                }
            };

            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                @Override
                public ScanReadMode getBatchReadMode() {
                    return ScanReadMode.IO;
                }

                @Override
                public int getBatchReadWorkerCount() {
                    return 2;
                }

                @Override
                public FilesFacade getFilesFacade() {
                    return faultFf;
                }

                @Override
                public CharSequence getSqlCopyInputRoot() {
                    return root;
                }

                @Override
                public ScanReadMode resolveBatchReadMode() {
                    return ScanReadMode.IO;
                }
            };

            final String sql = "SELECT sum(d), count(*) FROM read_parquet('" + file + "') WHERE b IN (1, 11, 21)";
            final StringSink expected = new StringSink();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            printSql(sql, expected);

            try (
                    CairoEngine eng = new CairoEngine(cfg);
                    SqlCompiler compiler = eng.getSqlCompiler();
                    SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(eng, 2)
            ) {
                ctx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                    failNextRead.set(true);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        while (cursor.hasNext()) {
                            // drain
                        }
                        Assert.fail("expected I/O read failure");
                    } catch (CairoException | SqlException expectedErr) {
                        // expected
                    }
                    assertZeroTrackedMemory(ctx);

                    // Clean re-execution on same factory succeeds!
                    failNextRead.set(false);
                    runAndAssertCursor(factory, ctx, expected);
                    assertZeroTrackedMemory(ctx);
                }
            }
        });
    }

    @Test
    public void testDirectIoDictionaryEliminatedZeroRowRgsDoNotTriggerFalseLateCollapse() throws Exception {
        assertMemoryLeak(() -> {
            // 24 RGs x 1,000 rows: dictionary-encoded tag column has only 'miss_0'..'miss_3' in
            // 22 RGs and 'hit' in the last 2 RGs. Under direct_io (4 KiB aligned reads), reading a
            // tiny dictionary page on a 0-row dictionary-eliminated RG can read 4 KiB > filterBytes,
            // which must record effectiveLateRead = 0 (hadAnyBatch == false) and NOT collapse late-read!
            execute("""
                    CREATE TABLE dict_elim_24rg AS (
                        SELECT
                            '2024-06-01T00:00:00'::TIMESTAMP + x * 1_000L ts,
                            CASE
                                WHEN x > 22_000 AND x % 25 = 0 THEN 'hit'
                                ELSE 'miss_' || (x % 4)
                            END tag,
                            'wide_late_payload_string_that_must_be_skipped_when_dict_eliminates_rg_' || (x % 5_000) payload
                        FROM long_sequence(24_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            final String file = "dict_elim_24rg.parquet";
            exportTableToParquet("dict_elim_24rg", file, 1_000, 4_096, ParquetCompression.COMPRESSION_UNCOMPRESSED);

            final String selectiveSql = "SELECT sum(length(payload)) s, count(*) c FROM read_parquet('" + file + "') WHERE tag = 'hit'";
            final String fullSql = "SELECT sum(length(payload)) s FROM read_parquet('" + file + "')";
            final StringSink expected = new StringSink();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            printSql(selectiveSql, expected);

            for (String mode : EXPLICIT_MODES) {
                final ScanReadMode readMode = "direct_io".equals(mode) ? ScanReadMode.DIRECT_IO : ScanReadMode.IO;
                final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public ScanReadMode getBatchReadMode() {
                        return readMode;
                    }

                    @Override
                    public int getBatchReadWorkerCount() {
                        return 2;
                    }

                    @Override
                    public CharSequence getSqlCopyInputRoot() {
                        return root;
                    }

                    @Override
                    public ScanReadMode resolveBatchReadMode() {
                        return readMode;
                    }
                };

                try (
                        CairoEngine eng = new CairoEngine(cfg);
                        SqlCompiler compiler = eng.getSqlCompiler();
                        SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(eng, 2)
                ) {
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    final PlanAnalysis fullEv = runWithMetrics(compiler, ctx, fullSql);
                    final PlanAnalysis selEv;
                    try (RecordCursorFactory factory = compiler.compile(selectiveSql, ctx).getRecordCursorFactory()) {
                        selEv = runAndAssertCursor(factory, ctx, expected);
                    }
                    final long selRead = selEv.getMetric(PlanAnalysis.Metric.READ_BYTES);
                    final long fullRead = fullEv.getMetric(PlanAnalysis.Metric.READ_BYTES);
                    Assert.assertTrue(
                            "0-row dict-eliminated RGs in " + mode + " must not falsely collapse late-read "
                                    + "[selRead=" + selRead + ", fullRead=" + fullRead + ']',
                            selRead < fullRead / 2
                    );
                    assertZeroTrackedMemory(ctx);
                }
            }
        });
    }

    @Test
    public void testWideChunkWindowCapacityBoundsAheadMemory() throws Exception {
        assertMemoryLeak(() -> {
            // Narrow filter column `k` (~16 KiB/RG) paired with wide projected column `payload` (~1.2 MiB/RG)
            // across 20 RGs: ahead budgeting must account full ChunkWindow capacity rather than only
            // subsetRowGroupBytes(k) so multi-RG prefetch never over-allocates beyond MAX_AHEAD_BYTES.
            execute("""
                    CREATE TABLE wide_window_20rg AS (
                        SELECT
                            '2024-07-01T00:00:00'::TIMESTAMP + x * 1_000L ts,
                            (x % 100)::INT k,
                            'wide_payload_padding_0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_' || (x % 4_000) payload
                        FROM long_sequence(80_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            final String file = "wide_window_20rg.parquet";
            exportTableToParquet("wide_window_20rg", file, 4_000, 16_384, ParquetCompression.COMPRESSION_UNCOMPRESSED);

            final String sql = "SELECT sum(length(payload)), count(*) FROM read_parquet('" + file + "') WHERE k < 10";
            for (String mode : ALL_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
                assertBatchMatchesLegacy(sql);
            }
        });
    }

    private void assertBatchMatchesLegacy(String sql) throws Exception {
        final StringSink expected = new StringSink();
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            printSql(sql, expected);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql);
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                cursor.toTop();
                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            }
            assertZeroTrackedMemory(sqlExecutionContext);
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private static void assertZeroTrackedMemory(SqlExecutionContext context) {
        final MemoryTracker tracker = context.getMemoryTracker();
        if (tracker != null) {
            Assert.assertEquals("leaked query tracked memory", 0L, tracker.getUsed());
        }
    }

    private void exportTableToParquet(
            String tableName,
            String fileName,
            long rowGroupSize,
            long dataPageSize,
            int compression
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
                    true,
                    false,
                    rowGroupSize,
                    dataPageSize,
                    ParquetVersion.PARQUET_VERSION_V1,
                    0.0
            );
        }
    }

    private static PlanAnalysis runAndAssertCursor(
            RecordCursorFactory factory,
            SqlExecutionContext ctx,
            CharSequence expected
    ) throws SqlException {
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursor cursor = factory.getCursor(ctx)
        ) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            return metrics.metrics();
        }
    }

    private static PlanAnalysis runWithMetrics(SqlCompiler compiler, SqlExecutionContext ctx, String sql) throws Exception {
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(ctx)
        ) {
            while (cursor.hasNext()) {
                // drain
            }
            return metrics.metrics();
        }
    }
}
