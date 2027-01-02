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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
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
import io.questdb.std.MemoryTracker;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Verifies SIMD {@code ScanPrefilter} pushdown on Parquet scans across {@code mmap}, {@code io},
 * and {@code direct_io} modes for both native {@code FORMAT PARQUET} tables and external
 * {@code read_parquet()} files.
 */
public class ParquetScanPrefilterTest extends AbstractCairoTest {
    private static final ScanReadMode[] ALL_MODES = {ScanReadMode.MMAP, ScanReadMode.IO, ScanReadMode.DIRECT_IO};

    @Before
    @Override
    public void setUp() {
        super.setUp();
        inputRoot = root;
    }

    @After
    @Override
    public void tearDown() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, ScanReadMode.MMAP.getName());
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
        super.tearDown();
    }

    @Test
    public void testParquetTableScanPrefilterAllReadModes() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16_384);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                // 1. Disjoint key ranges across partitions: partition 1 holds keys 0..999 (admitting freezes
                //    the cap set); partitions 2..6 hold keys 10_000..49_999 (0 surviving rows in later RGs!).
                engine.execute(
                        """
                                CREATE TABLE pq_disjoint AS (
                                    SELECT
                                        CASE WHEN x <= 8_000 THEN (x % 500)::LONG ELSE (10_000 + (x % 20_000))::LONG END UserID,
                                        rpad(('disjoint_phrase_' || (x % 1_000))::VARCHAR, 256, 'p')::VARCHAR SearchPhrase,
                                        rpad(('https://example.test/disjoint/' || x::VARCHAR)::VARCHAR, 256, 'u')::VARCHAR URL,
                                        ('2024-01-01'::TIMESTAMP + ((x - 1) / 8_000) * 86_400_000_000L + ((x - 1) % 8_000) * 1_000L)::TIMESTAMP ts
                                    FROM long_sequence(48_000)
                                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                                """,
                        context
                );
                engine.execute("ALTER TABLE pq_disjoint CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'", context);

                // 2. Sparse survival across all partitions (~0.5% survival per frozen key set -> OffsetIndex page skipping).
                engine.execute(
                        """
                                CREATE TABLE pq_sparse AS (
                                    SELECT
                                        ((x * 6364136223846793005L + 1442695040888963407L) % 4_000) UserID,
                                        rpad(('sparse_phrase_' || (x % 2_000))::VARCHAR, 256, 's')::VARCHAR SearchPhrase,
                                        rpad(('https://example.test/sparse/' || x::VARCHAR)::VARCHAR, 256, 'q')::VARCHAR URL,
                                        ('2024-01-01'::TIMESTAMP + ((x - 1) / 8_000) * 86_400_000_000L + ((x - 1) % 8_000) * 1_000L)::TIMESTAMP ts
                                    FROM long_sequence(48_000)
                                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                                """,
                        context
                );
                engine.execute("ALTER TABLE pq_sparse CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'", context);

                // 3. Skewed high-hit-rate (UserID constant 7 -> MATCH_ALL / adaptive dense fallback).
                engine.execute(
                        """
                                CREATE TABLE pq_dense AS (
                                    SELECT
                                        7L UserID,
                                        rpad(('dense_phrase_' || (x % 500))::VARCHAR, 192, 'd')::VARCHAR SearchPhrase,
                                        ('2024-01-01'::TIMESTAMP + ((x - 1) / 8_000) * 86_400_000_000L + ((x - 1) % 8_000) * 1_000L)::TIMESTAMP ts
                                    FROM long_sequence(32_000)
                                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                                """,
                        context
                );
                engine.execute("ALTER TABLE pq_dense CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'", context);

                final String disjointBase = "SELECT UserID, SearchPhrase, count(*) c FROM pq_disjoint GROUP BY UserID, SearchPhrase";
                final String sparseBase = "SELECT UserID, SearchPhrase, count(*) c FROM pq_sparse GROUP BY UserID, SearchPhrase";
                final String denseBase = "SELECT UserID, SearchPhrase, count(*) c FROM pq_dense GROUP BY UserID, SearchPhrase";
                final HashMap<String, String> disjointRef = buildDisjointOracle();
                final HashMap<String, Long> sparseCounts = buildSparseCounts();
                final HashMap<String, String> sparseRef = longCountsToStrings(sparseCounts);
                final HashMap<String, String> denseRef = buildDenseOracle();
                final String expectedOrderedQ17 = buildOrderedQ17Expected(sparseCounts);

                final String orderedQ17 = "SELECT UserID, SearchPhrase, count(*) c FROM pq_sparse "
                        + "GROUP BY UserID, SearchPhrase ORDER BY c DESC, UserID ASC, SearchPhrase ASC LIMIT 10";

                for (ScanReadMode mode : ALL_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode.getName());
                    assertUnorderedMatchesOracle(compiler, context, disjointBase + " LIMIT 10", 2, 10, disjointRef);
                    assertUnorderedMatchesOracle(compiler, context, sparseBase + " LIMIT 10", 2, 10, sparseRef);
                    assertUnorderedMatchesOracle(compiler, context, denseBase + " LIMIT 10", 2, 10, denseRef);
                    assertExactBatch(compiler, context, orderedQ17, expectedOrderedQ17);

                    if (mode != ScanReadMode.MMAP) {
                        final PlanAnalysis uncappedDisjoint = measureMetrics(compiler, context, disjointBase, 2, disjointRef.size(), disjointRef);
                        final PlanAnalysis cappedDisjoint = measureMetrics(compiler, context, disjointBase + " LIMIT 10", 2, 10, disjointRef);
                        Assert.assertTrue(
                                mode + ": expected disjoint prefilter READ_BYTES ("
                                        + cappedDisjoint.getMetric(PlanAnalysis.Metric.READ_BYTES)
                                        + ") < 50% of uncapped ("
                                        + uncappedDisjoint.getMetric(PlanAnalysis.Metric.READ_BYTES) + ")",
                                cappedDisjoint.getMetric(PlanAnalysis.Metric.READ_BYTES) * 2
                                        < uncappedDisjoint.getMetric(PlanAnalysis.Metric.READ_BYTES)
                        );
                        Assert.assertTrue(
                                mode + ": expected disjoint prefilter DECOMPRESSED_PAGES ("
                                        + cappedDisjoint.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                                        + ") < uncapped ("
                                        + uncappedDisjoint.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) + ")",
                                cappedDisjoint.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                                        < uncappedDisjoint.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                        );

                        final PlanAnalysis uncappedSparse = measureMetrics(compiler, context, sparseBase, 2, sparseRef.size(), sparseRef);
                        final PlanAnalysis cappedSparse = measureMetrics(compiler, context, sparseBase + " LIMIT 10", 2, 10, sparseRef);
                        Assert.assertTrue(
                                mode + ": expected sparse prefilter READ_BYTES ("
                                        + cappedSparse.getMetric(PlanAnalysis.Metric.READ_BYTES)
                                        + ") < uncapped ("
                                        + uncappedSparse.getMetric(PlanAnalysis.Metric.READ_BYTES) + ")",
                                cappedSparse.getMetric(PlanAnalysis.Metric.READ_BYTES)
                                        < uncappedSparse.getMetric(PlanAnalysis.Metric.READ_BYTES)
                        );
                    } else {
                        // With a query memory limit set on mmap, DecodeWindows tracks DECOMPRESSED_PAGES directly.
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 32L << 20);
                        try {
                            final PlanAnalysis uncappedDisjoint = measureMetrics(compiler, context, disjointBase, 2, disjointRef.size(), disjointRef);
                            final PlanAnalysis cappedDisjoint = measureMetrics(compiler, context, disjointBase + " LIMIT 10", 2, 10, disjointRef);
                            Assert.assertTrue(
                                    "mmap: expected disjoint prefilter DECOMPRESSED_PAGES ("
                                            + cappedDisjoint.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                                            + ") < uncapped ("
                                            + uncappedDisjoint.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) + ")",
                                    cappedDisjoint.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                                            < uncappedDisjoint.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                            );
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, ScanReadMode.MMAP.getName());
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testReadParquetScanPrefilterAllReadModes() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.execute(
                        """
                                CREATE TABLE ext_q17_src AS (
                                    SELECT
                                        CASE WHEN x <= 4_000 THEN (x % 400)::LONG ELSE (50_000 + (x % 30_000))::LONG END UserID,
                                        concat('ext_phrase_', (x * 2_654_435_761L)::VARCHAR, '_', ((x * 4_294_967_291L) % 999_999_937L)::VARCHAR, '_', (x % 50_000)::VARCHAR, '_', ((x * 6_364_136_223_846_793_005L) % 999_999_929L)::VARCHAR)::VARCHAR SearchPhrase,
                                        rpad(('https://ext.test/' || x::VARCHAR)::VARCHAR, 256, 'w')::VARCHAR URL,
                                        ('2024-01-01'::TIMESTAMP + (x - 1) * 1_000L)::TIMESTAMP ts
                                    FROM long_sequence(64_000)
                                )
                                """,
                        context
                );
                final String multiRgFile = "ext_q17_multi_rg.parquet";
                final String singleRgFile = "ext_q17_single_rg.parquet";
                exportParquet(engine, "ext_q17_src", multiRgFile, 4_000, 16_384, ParquetCompression.COMPRESSION_LZ4_RAW, ParquetVersion.PARQUET_VERSION_V2);
                // Single large RG exercises mapped admitting slice cap (ADMITTING_PARQUET_SLICE_LIMIT) on mmap.
                exportParquet(engine, "ext_q17_src", singleRgFile, 64_000, 16_384, ParquetCompression.COMPRESSION_ZSTD, ParquetVersion.PARQUET_VERSION_V2);

                final String multiBase = "SELECT UserID, SearchPhrase, count(*) c FROM read_parquet('" + multiRgFile + "', true) GROUP BY UserID, SearchPhrase";
                final String singleBase = "SELECT UserID, SearchPhrase, count(*) c FROM read_parquet('" + singleRgFile + "', true) GROUP BY UserID, SearchPhrase";
                final HashMap<String, String> multiRef = buildExtQ17Oracle();
                final HashMap<String, String> singleRef = multiRef;

                for (ScanReadMode mode : ALL_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode.getName());
                    assertUnorderedMatchesOracle(compiler, context, multiBase + " LIMIT 10", 2, 10, multiRef);
                    assertUnorderedMatchesOracle(compiler, context, singleBase + " LIMIT 10", 2, 10, singleRef);

                    if (mode != ScanReadMode.MMAP) {
                        final PlanAnalysis uncapped = measureMetrics(compiler, context, multiBase, 2, multiRef.size(), multiRef);
                        final PlanAnalysis capped = measureMetrics(compiler, context, multiBase + " LIMIT 10", 2, 10, multiRef);
                        Assert.assertTrue(
                                mode + " read_parquet: expected capped READ_BYTES ("
                                        + capped.getMetric(PlanAnalysis.Metric.READ_BYTES)
                                        + ") < 50% of uncapped ("
                                        + uncapped.getMetric(PlanAnalysis.Metric.READ_BYTES) + ")",
                                capped.getMetric(PlanAnalysis.Metric.READ_BYTES) * 2
                                        < uncapped.getMetric(PlanAnalysis.Metric.READ_BYTES)
                        );
                        Assert.assertTrue(
                                mode + " read_parquet: expected capped DECOMPRESSED_PAGES ("
                                        + capped.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                                        + ") < uncapped ("
                                        + uncapped.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) + ")",
                                capped.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                                        < uncapped.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                        );
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, ScanReadMode.MMAP.getName());
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testParquetScanPrefilterEdgeCasesAndResilience() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16_384);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                // 1. NULL keys + column_top (ALTER TABLE ADD COLUMN on Parquet partition).
                engine.execute(
                        """
                                CREATE TABLE pq_coltop AS (
                                    SELECT
                                        rpad(('top_p1_' || (x % 500))::VARCHAR, 192, 't')::VARCHAR SearchPhrase,
                                        (x % 100)::LONG v,
                                        ('2024-01-01'::TIMESTAMP + ((x - 1) / 8_000) * 86_400_000_000L + ((x - 1) % 8_000) * 1_000L)::TIMESTAMP ts
                                    FROM long_sequence(16_000)
                                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                                """,
                        context
                );
                engine.execute("ALTER TABLE pq_coltop CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'", context);
                engine.execute("ALTER TABLE pq_coltop ADD COLUMN UserID LONG", context);
                engine.execute(
                        """
                                INSERT INTO pq_coltop
                                SELECT
                                    rpad(('top_p3_' || (x % 500))::VARCHAR, 192, 'z')::VARCHAR,
                                    (x % 100)::LONG,
                                    ('2024-01-03'::TIMESTAMP + ((x - 1) / 8_000) * 86_400_000_000L + ((x - 1) % 8_000) * 1_000L)::TIMESTAMP,
                                    CASE WHEN x % 37 = 0 THEN NULL::LONG ELSE (x % 3_000)::LONG END
                                FROM long_sequence(16_000)
                                """,
                        context
                );
                engine.execute("ALTER TABLE pq_coltop CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-03'", context);

                // 2. ALTER COLUMN TYPE (INT -> LONG lazy conversion on Parquet partition -> safe fallback).
                engine.execute(
                        """
                                CREATE TABLE pq_typecast AS (
                                    SELECT
                                        (x % 2_000)::INT UserID,
                                        rpad(('cast_phrase_' || (x % 500))::VARCHAR, 160, 'c')::VARCHAR SearchPhrase,
                                        ('2024-01-01'::TIMESTAMP + ((x - 1) / 8_000) * 86_400_000_000L + ((x - 1) % 8_000) * 1_000L)::TIMESTAMP ts
                                    FROM long_sequence(16_000)
                                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                                """,
                        context
                );
                engine.execute("ALTER TABLE pq_typecast CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'", context);
                engine.execute("ALTER TABLE pq_typecast ALTER COLUMN UserID TYPE LONG", context);
                engine.execute(
                        """
                                INSERT INTO pq_typecast
                                SELECT
                                    (100_000L + (x % 2_000))::LONG,
                                    rpad(('cast_p3_' || (x % 500))::VARCHAR, 160, 'k')::VARCHAR,
                                    ('2024-01-03'::TIMESTAMP + (x - 1) * 1_000L)::TIMESTAMP
                                FROM long_sequence(8_000)
                                """,
                        context
                );
                engine.execute("ALTER TABLE pq_typecast CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-03'", context);

                // 3. Mixed Native + Parquet table.
                engine.execute(
                        """
                                CREATE TABLE pq_mixed AS (
                                    SELECT
                                        ((x * 6364136223846793005L + 1442695040888963407L) % 3_000) UserID,
                                        rpad(('mix_phrase_' || (x % 1_000))::VARCHAR, 256, 'm')::VARCHAR SearchPhrase,
                                        ('2024-01-01'::TIMESTAMP + ((x - 1) / 8_000) * 86_400_000_000L + ((x - 1) % 8_000) * 1_000L)::TIMESTAMP ts
                                    FROM long_sequence(32_000)
                                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                                """,
                        context
                );
                engine.execute("ALTER TABLE pq_mixed CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'", context);

                // 4. Skewed dense Parquet table for chunked decodeFullPayload under tight MemoryTracker limits.
                engine.execute(
                        """
                                CREATE TABLE pq_oom_dense AS (
                                    SELECT
                                        42L UserID,
                                        rpad(('oom_dense_' || (x % 300))::VARCHAR, 320, 'o')::VARCHAR SearchPhrase,
                                        ('2024-01-01'::TIMESTAMP + ((x - 1) / 8_000) * 86_400_000_000L + ((x - 1) % 8_000) * 1_000L)::TIMESTAMP ts
                                    FROM long_sequence(32_000)
                                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                                """,
                        context
                );
                engine.execute("ALTER TABLE pq_oom_dense CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'", context);

                final String colTopBase = "SELECT UserID, SearchPhrase, count(*) c, sum(v) s FROM pq_coltop GROUP BY UserID, SearchPhrase";
                final String typeCastBase = "SELECT UserID, SearchPhrase, count(*) c FROM pq_typecast GROUP BY UserID, SearchPhrase";
                final String mixedBase = "SELECT UserID, SearchPhrase, count(*) c FROM pq_mixed GROUP BY UserID, SearchPhrase";
                final String oomDenseBase = "SELECT UserID, SearchPhrase, count(*) c FROM pq_oom_dense GROUP BY UserID, SearchPhrase";
                final HashMap<String, String> colTopRef = buildColTopOracle();
                final HashMap<String, String> typeCastRef = buildTypeCastOracle();
                final HashMap<String, String> mixedRef = buildMixedOracle();
                final HashMap<String, String> oomDenseRef = buildOomDenseOracle();

                for (ScanReadMode mode : ALL_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode.getName());
                    assertUnorderedMatchesOracle(compiler, context, colTopBase + " LIMIT 10", 2, 10, colTopRef);
                    assertUnorderedMatchesOracle(compiler, context, typeCastBase + " LIMIT 10", 2, 10, typeCastRef);
                    assertUnorderedMatchesOracle(compiler, context, mixedBase + " LIMIT 10", 2, 10, mixedRef);
                    assertUnorderedMatchesOracle(compiler, context, oomDenseBase + " LIMIT 10", 2, 10, oomDenseRef);

                    // Tight MemoryTracker OOM on both sparse mixed-Parquet and skewed dense Parquet: 0 memory leaks.
                    for (long limitBytes : new long[]{64 * 1024L, 256 * 1024L, 1024 * 1024L}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limitBytes);
                        try {
                            for (int q = 0; q < 2; q++) {
                                final String sql = (q == 0 ? mixedBase : oomDenseBase) + " LIMIT 10";
                                final HashMap<String, String> ref = q == 0 ? mixedRef : oomDenseRef;
                                final SqlExecutionContext tightCtx = TestUtils.createSqlExecutionCtx(engine, 4);
                                tightCtx.setQueryEngine(QueryEngine.BATCH);
                                try (RecordCursorFactory factory = compiler.compile(sql, tightCtx).getRecordCursorFactory()) {
                                    assertCursorMatchesOracle(factory, tightCtx, 2, 10, ref, mode + " limit=" + limitBytes);
                                } catch (CairoException e) {
                                    Assert.assertTrue("expected OOM, got: " + e.getMessage(), e.isOutOfMemory() || e.getMessage().contains("memory"));
                                }
                                assertZeroTrackedMemory(tightCtx);
                                Assert.assertTrue(engine.getFileReadPool().awaitIdle(10_000));
                            }
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                    }

                    // Mid-scan cancellation under Parquet prefilter: clean interruption, 0 memory leaks.
                    final AtomicInteger cancelBudget = new AtomicInteger(3);
                    final AtomicBoolean cancelTripped = new AtomicBoolean();
                    final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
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
                            if (cancelTripped.get() || cancelBudget.decrementAndGet() <= 0) {
                                cancelTripped.set(true);
                                throw CairoException.queryCancelled(-1);
                            }
                            super.statefulThrowExceptionIfTrippedNoThrottle();
                        }
                    };
                    final SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 4);
                    cancelCtx.with(context.getSecurityContext(), null, null, -1, breaker);
                    cancelCtx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(mixedBase + " LIMIT 10", cancelCtx).getRecordCursorFactory()) {
                        try (RecordCursor cursor = factory.getCursor(cancelCtx)) {
                            while (cursor.hasNext()) {
                                // drain until cancelled
                            }
                        }
                        Assert.fail("expected cancellation on " + mode);
                    } catch (CairoException e) {
                        Assert.assertTrue("expected interruption, got: " + e.getMessage(), e.isInterruption());
                    }
                    assertZeroTrackedMemory(cancelCtx);
                    Assert.assertTrue(engine.getFileReadPool().awaitIdle(10_000));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, ScanReadMode.MMAP.getName());
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testParquetTableIoOffsetIndexPageSkippingAndTransitions() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 32_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 32_768);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                // 1. Sparse FORMAT PARQUET table: every 32k-row RG exceeds MIN_IO_PAGE_INDEX_RG_BYTES
                //    (128 KiB compressed) and has 1 matching row across ~16 compressed payload pages per column
                //    so only OffsetIndex page skipping (not whole-RG skipping) cuts DECOMPRESSED_PAGES & READ_BYTES.
                engine.execute(
                        """
                                CREATE TABLE pq_oi_sparse AS (
                                    SELECT
                                        CASE
                                            WHEN x <= 1_000 THEN (x % 10)::LONG
                                            WHEN x % 32_000 = 1_500 THEN 1L
                                            ELSE (50_000 + x)::LONG
                                        END UserID,
                                        CASE
                                            WHEN x <= 1_000 THEN ('seed_' || (x % 10))::VARCHAR
                                            WHEN x % 32_000 = 1_500 THEN 'seed_1'::VARCHAR
                                            ELSE concat(
                                                'oi_', (x * 2_654_435_761L)::VARCHAR, '_',
                                                ((x * 4_294_967_291L) % 999_999_937L)::VARCHAR, '_',
                                                ((x * 6_364_136_223_846_793_005L) % 999_999_929L)::VARCHAR, '_',
                                                rpad('', 192, 'a')
                                            )::VARCHAR
                                        END SearchPhrase,
                                        CASE
                                            WHEN x <= 1_000 THEN ('url_' || (x % 10))::VARCHAR
                                            WHEN x % 32_000 = 1_500 THEN 'url_1'::VARCHAR
                                            ELSE concat(
                                                'https://oi.test/', ((x * 1_103_515_245L + 12_345L) % 999_999_893L)::VARCHAR, '/',
                                                ((x * 1_664_525L + 1_013_904_223L) % 999_999_797L)::VARCHAR, '/',
                                                rpad('', 192, 'u')
                                            )::VARCHAR
                                        END URL,
                                        ('2024-01-01'::TIMESTAMP + ((x - 1) / 32_000) * 86_400_000_000L + ((x - 1) % 32_000) * 1_000L)::TIMESTAMP ts
                                    FROM long_sequence(96_000)
                                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                                """,
                        context
                );
                // Insert a trailing day so all three 32k-row partitions are inactive and convert to Parquet.
                engine.execute("INSERT INTO pq_oi_sparse VALUES (999_999L, 'tail', 'tail_url', '2024-01-04T00:00:00.000000Z')", context);
                engine.execute("ALTER TABLE pq_oi_sparse CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-04'", context);

                // 2. Sparse -> dense transition table: Partition 1 freezes keys 0..9 then stays 0% sparse
                //    (isLastWindowPrefilter = true); Partitions 2..5 match 100% of rows on UserID with wide
                //    payloads, exercising decodeFullPayload Part 2+ and prefilter -> dense window sizing.
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 8_000);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16_384);
                engine.execute(
                        """
                                CREATE TABLE pq_transition AS (
                                    SELECT
                                        CASE
                                            WHEN x <= 500 THEN (x % 10)::LONG
                                            WHEN x <= 8_000 THEN (100_000 + x)::LONG
                                            ELSE (x % 10)::LONG
                                        END UserID,
                                        CASE
                                            WHEN x <= 500 THEN rpad(('tr_seed_' || (x % 10))::VARCHAR, 384, 't')::VARCHAR
                                            WHEN x <= 8_000 THEN rpad(('tr_miss_' || x::VARCHAR)::VARCHAR, 384, 'm')::VARCHAR
                                            ELSE rpad(('tr_seed_' || (x % 10))::VARCHAR, 384, 't')::VARCHAR
                                        END SearchPhrase,
                                        rpad(('https://transition.test/' || x::VARCHAR)::VARCHAR, 384, 'u')::VARCHAR URL,
                                        ('2024-01-01'::TIMESTAMP + ((x - 1) / 8_000) * 86_400_000_000L + ((x - 1) % 8_000) * 1_000L)::TIMESTAMP ts
                                    FROM long_sequence(40_000)
                                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                                """,
                        context
                );
                engine.execute("INSERT INTO pq_transition VALUES (999_999L, 'tail', 'tail_url', '2024-01-06T00:00:00.000000Z')", context);
                engine.execute("ALTER TABLE pq_transition CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-06'", context);

                final String oiBase = "SELECT UserID, SearchPhrase, URL, count(*) c FROM pq_oi_sparse GROUP BY UserID, SearchPhrase, URL";
                final String trBase = "SELECT UserID, SearchPhrase, count(*) c, sum(length_bytes(URL)) ulen FROM pq_transition GROUP BY UserID, SearchPhrase";
                final HashMap<String, String> oiRef = buildOiSparseOracle();
                final HashMap<String, String> trRef = buildTransitionOracle();

                for (ScanReadMode mode : new ScanReadMode[]{ScanReadMode.IO, ScanReadMode.DIRECT_IO}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode.getName());
                    final PlanAnalysis uncapped = measureMetrics(compiler, context, oiBase, 3, oiRef.size(), oiRef);
                    final PlanAnalysis capped = measureMetrics(compiler, context, oiBase + " LIMIT 10", 3, 10, oiRef);
                    Assert.assertTrue(
                            mode + " FORMAT PARQUET OffsetIndex: expected capped READ_BYTES ("
                                    + capped.getMetric(PlanAnalysis.Metric.READ_BYTES)
                                    + ") < 50% of uncapped ("
                                    + uncapped.getMetric(PlanAnalysis.Metric.READ_BYTES) + ")",
                            capped.getMetric(PlanAnalysis.Metric.READ_BYTES) * 2
                                    < uncapped.getMetric(PlanAnalysis.Metric.READ_BYTES)
                    );
                    Assert.assertTrue(
                            mode + " FORMAT PARQUET OffsetIndex: expected capped DECOMPRESSED_PAGES ("
                                    + capped.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                                    + ") < 50% of uncapped ("
                                    + uncapped.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) + ")",
                            capped.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) * 2
                                    < uncapped.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                    );
                }

                // Verify sparse -> dense transition across all modes under both unlimited and windowed budgets.
                for (ScanReadMode mode : ALL_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode.getName());
                    for (long limitBytes : new long[]{0L, 8L << 20}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limitBytes);
                        try {
                            final PlanAnalysis m = measureMetrics(compiler, context, trBase + " LIMIT 10", 2, 10, trRef);
                            if (limitBytes > 0L) {
                                Assert.assertTrue(
                                        mode + ": expected windowed prefilter->dense transition (DECODE_WINDOWS > 0)",
                                        m.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > 0
                                );
                            }
                            assertUnorderedMatchesOracle(compiler, context, trBase + " LIMIT 10", 2, 10, trRef);
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, ScanReadMode.MMAP.getName());
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testParquetScanPrefilterBackwardAndNonWindowedSparseSlice() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16_384);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                // 1. Backward scan sparse & dense Parquet tables (isBackward == true via ORDER BY ts DESC + first()).
                engine.execute(
                        """
                                CREATE TABLE pq_bwd_sparse AS (
                                    SELECT
                                        CASE
                                            WHEN x > 31_000 THEN (x % 10)::LONG
                                            WHEN x % 200 = 0 THEN ((x / 200) % 10)::LONG
                                            ELSE (50_000 + x)::LONG
                                        END UserID,
                                        CASE
                                            WHEN x > 31_000 THEN rpad(('bwd_seed_' || (x % 10))::VARCHAR, 256, 'b')::VARCHAR
                                            WHEN x % 200 = 0 THEN rpad(('bwd_seed_' || ((x / 200) % 10))::VARCHAR, 256, 'b')::VARCHAR
                                            ELSE rpad(('bwd_miss_' || x::VARCHAR)::VARCHAR, 256, 'm')::VARCHAR
                                        END SearchPhrase,
                                        x::LONG v,
                                        ('2024-01-01'::TIMESTAMP + ((x - 1) / 8_000) * 86_400_000_000L + ((x - 1) % 8_000) * 1_000L)::TIMESTAMP ts
                                    FROM long_sequence(32_000)
                                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                                """,
                        context
                );
                engine.execute("ALTER TABLE pq_bwd_sparse CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'", context);

                engine.execute(
                        """
                                CREATE TABLE pq_bwd_dense AS (
                                    SELECT
                                        7L UserID,
                                        rpad(('bwd_dense_' || (x % 10))::VARCHAR, 256, 'd')::VARCHAR SearchPhrase,
                                        x::LONG v,
                                        ('2024-01-01'::TIMESTAMP + ((x - 1) / 8_000) * 86_400_000_000L + ((x - 1) % 8_000) * 1_000L)::TIMESTAMP ts
                                    FROM long_sequence(32_000)
                                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                                """,
                        context
                );
                engine.execute("ALTER TABLE pq_bwd_dense CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'", context);

                final String bwdSparseBase = "SELECT UserID, SearchPhrase, first(v) fv, last(v) lv, count(*) c "
                        + "FROM (SELECT * FROM pq_bwd_sparse ORDER BY ts DESC) GROUP BY UserID, SearchPhrase";
                final String bwdDenseBase = "SELECT UserID, SearchPhrase, first(v) fv, last(v) lv, count(*) c "
                        + "FROM (SELECT * FROM pq_bwd_dense ORDER BY ts DESC) GROUP BY UserID, SearchPhrase";
                // Since v = x is strictly monotonic with ts, in ORDER BY ts DESC order first(v) == max(v) and last(v) == min(v).
                final HashMap<String, String> bwdSparseRef = buildBwdSparseOracle();
                final HashMap<String, String> bwdDenseRef = buildBwdDenseOracle();

                // Verify EXPLAIN plans use a backward scan on the Parquet table.
                context.setQueryEngine(QueryEngine.BATCH);
                final StringSink explainOut = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + bwdSparseBase + " LIMIT 10", explainOut);
                Assert.assertTrue(
                        "expected backward scan (order: ts desc) in EXPLAIN plan, got:\n" + explainOut,
                        explainOut.toString().contains("order: ts desc")
                );

                for (ScanReadMode mode : ALL_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode.getName());
                    for (long limitBytes : new long[]{0L, 8L << 20}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limitBytes);
                        try {
                            final PlanAnalysis sparseMetrics = measureMetrics(compiler, context, bwdSparseBase + " LIMIT 10", 2, 10, bwdSparseRef);
                            final PlanAnalysis denseMetrics = measureMetrics(compiler, context, bwdDenseBase + " LIMIT 10", 2, 10, bwdDenseRef);
                            if (limitBytes > 0L) {
                                Assert.assertTrue(
                                        mode + ": expected windowed backward sparse prefilter (DECODE_WINDOWS > 0)",
                                        sparseMetrics.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > 0
                                );
                                Assert.assertTrue(
                                        mode + ": expected windowed backward dense prefilter (DECODE_WINDOWS > 0)",
                                        denseMetrics.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > 0
                                );
                            }
                            assertUnorderedMatchesOracle(compiler, context, bwdSparseBase + " LIMIT 10", 2, 10, bwdSparseRef);
                            assertUnorderedMatchesOracle(compiler, context, bwdDenseBase + " LIMIT 10", 2, 10, bwdDenseRef);
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                    }
                }

                // 2. Non-windowed sparse row > 0 slice on mmap (unlimited memory, single 100k-row RG >
                //    ADMITTING_PARQUET_SLICE_LIMIT = 65_536 so Slice 2 has row > 0 and ~2% survival < 25%).
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16_384);
                engine.execute(
                        """
                                CREATE TABLE pq_big_single_rg AS (
                                    SELECT
                                        CASE
                                            WHEN x <= 8_000 THEN (x % 10)::LONG
                                            WHEN x % 50 = 0 THEN ((x / 50) % 10)::LONG
                                            ELSE (200_000 + x)::LONG
                                        END UserID,
                                        CASE
                                            WHEN x <= 8_000 THEN rpad(('nr_seed_' || (x % 10))::VARCHAR, 128, 'n')::VARCHAR
                                            WHEN x % 50 = 0 THEN rpad(('nr_seed_' || ((x / 50) % 10))::VARCHAR, 128, 'n')::VARCHAR
                                            ELSE rpad(('nr_miss_' || x::VARCHAR)::VARCHAR, 128, 'x')::VARCHAR
                                        END SearchPhrase,
                                        ('2024-01-01'::TIMESTAMP + (x - 1) * 1_000L)::TIMESTAMP ts
                                    FROM long_sequence(100_000)
                                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                                """,
                        context
                );
                final String singleRgFile = "non_windowed_sparse_slice.parquet";
                exportParquet(engine, "pq_big_single_rg", singleRgFile, 100_000, 16_384, ParquetCompression.COMPRESSION_LZ4_RAW, ParquetVersion.PARQUET_VERSION_V2);
                // Insert a trailing day so the 100k-row 2024-01-01 partition is inactive and converts to Parquet.
                engine.execute("INSERT INTO pq_big_single_rg VALUES (999_999L, 'tail', '2024-01-02T00:00:00.000000Z')", context);
                engine.execute("ALTER TABLE pq_big_single_rg CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'", context);

                final String singleTblBase = "SELECT UserID, SearchPhrase, count(*) c FROM pq_big_single_rg GROUP BY UserID, SearchPhrase";
                final String singleExtBase = "SELECT UserID, SearchPhrase, count(*) c FROM read_parquet('" + singleRgFile + "', true) GROUP BY UserID, SearchPhrase";
                final HashMap<String, String> singleExtRef = buildBigSingleRgOracle(false);
                final HashMap<String, String> singleTblRef = buildBigSingleRgOracle(true);

                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, ScanReadMode.MMAP.getName());
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                assertUnorderedMatchesOracle(compiler, context, singleTblBase + " LIMIT 10", 2, 10, singleTblRef);
                assertUnorderedMatchesOracle(compiler, context, singleExtBase + " LIMIT 10", 2, 10, singleExtRef);
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, ScanReadMode.MMAP.getName());
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    private static void assertCursorMatchesOracle(
            RecordCursorFactory factory,
            SqlExecutionContext context,
            int keyColumnCount,
            int expectedRowCount,
            HashMap<String, String> oracle,
            String label
    ) throws SqlException {
        final RecordMetadata meta = factory.getMetadata();
        for (int run = 0; run < 2; run++) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                verifyCursorPass(cursor, meta, keyColumnCount, expectedRowCount, oracle, label + " run=" + run);
                cursor.toTop();
                verifyCursorPass(cursor, meta, keyColumnCount, expectedRowCount, oracle, label + " toTop run=" + run);
            }
            assertZeroTrackedMemory(context);
        }
    }

    private static void assertExactBatch(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int run = 0; run < 2; run++) {
                final StringSink batchOut = new StringSink();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    printCursor(cursor, factory.getMetadata(), batchOut);
                    Assert.assertEquals(sql + " run=" + run, expected, batchOut.toString());
                    cursor.toTop();
                    final StringSink toTopOut = new StringSink();
                    printCursor(cursor, factory.getMetadata(), toTopOut);
                    Assert.assertEquals(sql + " toTop run=" + run, expected, toTopOut.toString());
                }
                assertZeroTrackedMemory(context);
            }
        }
    }

    private static void assertUnorderedMatchesOracle(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            int keyColumnCount,
            int expectedRowCount,
            HashMap<String, String> oracle
    ) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            assertCursorMatchesOracle(factory, context, keyColumnCount, expectedRowCount, oracle, sql);
        }
    }

    private static void assertZeroTrackedMemory(SqlExecutionContext context) {
        final MemoryTracker tracker = context.getMemoryTracker();
        if (tracker != null) {
            Assert.assertEquals("leaked query tracked memory", 0L, tracker.getUsed());
        }
    }

    private static HashMap<String, String> buildBigSingleRgOracle(boolean includeTail) {
        final HashMap<String, Long> counts = new HashMap<>();
        for (long x = 1; x <= 100_000; x++) {
            final long uid = x <= 8_000 ? (x % 10) : (x % 50 == 0 ? ((x / 50) % 10) : 200_000L + x);
            final String phrase = x <= 8_000
                    ? rpad("nr_seed_" + (x % 10), 128, 'n')
                    : (x % 50 == 0 ? rpad("nr_seed_" + ((x / 50) % 10), 128, 'n') : rpad("nr_miss_" + x, 128, 'x'));
            counts.merge(uid + "\t" + phrase, 1L, Long::sum);
        }
        if (includeTail) {
            counts.merge("999999\ttail", 1L, Long::sum);
        }
        return longCountsToStrings(counts);
    }

    private static HashMap<String, String> buildBwdDenseOracle() {
        final HashMap<String, long[]> agg = new HashMap<>();
        for (long x = 1; x <= 32_000; x++) {
            final String key = "7\t" + rpad("bwd_dense_" + (x % 10), 256, 'd');
            final long[] st = agg.computeIfAbsent(key, _ -> new long[]{Long.MIN_VALUE, Long.MAX_VALUE, 0L});
            if (x > st[0]) {
                st[0] = x;
            }
            if (x < st[1]) {
                st[1] = x;
            }
            st[2]++;
        }
        final HashMap<String, String> out = new HashMap<>(agg.size() * 2);
        for (Map.Entry<String, long[]> e : agg.entrySet()) {
            final long[] st = e.getValue();
            out.put(e.getKey(), st[0] + "\t" + st[1] + "\t" + st[2]);
        }
        return out;
    }

    private static HashMap<String, String> buildBwdSparseOracle() {
        final HashMap<String, long[]> agg = new HashMap<>();
        for (long x = 1; x <= 32_000; x++) {
            final long uid = x > 31_000 ? (x % 10) : (x % 200 == 0 ? ((x / 200) % 10) : 50_000L + x);
            final String phrase = x > 31_000
                    ? rpad("bwd_seed_" + (x % 10), 256, 'b')
                    : (x % 200 == 0 ? rpad("bwd_seed_" + ((x / 200) % 10), 256, 'b') : rpad("bwd_miss_" + x, 256, 'm'));
            final long[] st = agg.computeIfAbsent(uid + "\t" + phrase, _ -> new long[]{Long.MIN_VALUE, Long.MAX_VALUE, 0L});
            if (x > st[0]) {
                st[0] = x;
            }
            if (x < st[1]) {
                st[1] = x;
            }
            st[2]++;
        }
        final HashMap<String, String> out = new HashMap<>(agg.size() * 2);
        for (Map.Entry<String, long[]> e : agg.entrySet()) {
            final long[] st = e.getValue();
            out.put(e.getKey(), st[0] + "\t" + st[1] + "\t" + st[2]);
        }
        return out;
    }

    private static HashMap<String, String> buildColTopOracle() {
        final HashMap<String, long[]> agg = new HashMap<>();
        for (long x = 1; x <= 16_000; x++) {
            final String key = "null\t" + rpad("top_p1_" + (x % 500), 192, 't');
            final long[] st = agg.computeIfAbsent(key, _ -> new long[2]);
            st[0]++;
            st[1] += x % 100;
        }
        for (long x = 1; x <= 16_000; x++) {
            final String uid = x % 37 == 0 ? "null" : Long.toString(x % 3_000);
            final String key = uid + "\t" + rpad("top_p3_" + (x % 500), 192, 'z');
            final long[] st = agg.computeIfAbsent(key, _ -> new long[2]);
            st[0]++;
            st[1] += x % 100;
        }
        final HashMap<String, String> out = new HashMap<>(agg.size() * 2);
        for (Map.Entry<String, long[]> e : agg.entrySet()) {
            final long[] st = e.getValue();
            out.put(e.getKey(), st[0] + "\t" + st[1]);
        }
        return out;
    }

    private static HashMap<String, String> buildDenseOracle() {
        final HashMap<String, Long> counts = new HashMap<>();
        for (long x = 1; x <= 32_000; x++) {
            counts.merge("7\t" + rpad("dense_phrase_" + (x % 500), 192, 'd'), 1L, Long::sum);
        }
        return longCountsToStrings(counts);
    }

    private static HashMap<String, String> buildDisjointOracle() {
        final HashMap<String, Long> counts = new HashMap<>();
        for (long x = 1; x <= 48_000; x++) {
            final long uid = x <= 8_000 ? (x % 500) : (10_000L + (x % 20_000));
            final String phrase = rpad("disjoint_phrase_" + (x % 1_000), 256, 'p');
            counts.merge(uid + "\t" + phrase, 1L, Long::sum);
        }
        return longCountsToStrings(counts);
    }

    private static HashMap<String, String> buildExtQ17Oracle() {
        final HashMap<String, Long> counts = new HashMap<>();
        for (long x = 1; x <= 64_000; x++) {
            final long uid = x <= 4_000 ? (x % 400) : (50_000L + (x % 30_000));
            final String phrase = "ext_phrase_" + (x * 2_654_435_761L)
                    + "_" + ((x * 4_294_967_291L) % 999_999_937L)
                    + "_" + (x % 50_000)
                    + "_" + ((x * 6_364_136_223_846_793_005L) % 999_999_929L);
            counts.merge(uid + "\t" + phrase, 1L, Long::sum);
        }
        return longCountsToStrings(counts);
    }

    private static HashMap<String, String> buildMixedOracle() {
        final HashMap<String, Long> counts = new HashMap<>();
        for (long x = 1; x <= 32_000; x++) {
            final long uid = (x * 6364136223846793005L + 1442695040888963407L) % 3_000;
            final String phrase = rpad("mix_phrase_" + (x % 1_000), 256, 'm');
            counts.merge(uid + "\t" + phrase, 1L, Long::sum);
        }
        return longCountsToStrings(counts);
    }

    private static HashMap<String, String> buildOiSparseOracle() {
        final String padA = "a".repeat(192);
        final String padU = "u".repeat(192);
        final HashMap<String, Long> counts = new HashMap<>();
        for (long x = 1; x <= 96_000; x++) {
            final long uid = x <= 1_000 ? (x % 10) : (x % 32_000 == 1_500 ? 1L : 50_000L + x);
            final String phrase;
            final String url;
            if (x <= 1_000) {
                phrase = "seed_" + (x % 10);
                url = "url_" + (x % 10);
            } else if (x % 32_000 == 1_500) {
                phrase = "seed_1";
                url = "url_1";
            } else {
                phrase = "oi_" + (x * 2_654_435_761L)
                        + "_" + ((x * 4_294_967_291L) % 999_999_937L)
                        + "_" + ((x * 6_364_136_223_846_793_005L) % 999_999_929L)
                        + "_" + padA;
                url = "https://oi.test/" + ((x * 1_103_515_245L + 12_345L) % 999_999_893L)
                        + "/" + ((x * 1_664_525L + 1_013_904_223L) % 999_999_797L)
                        + "/" + padU;
            }
            counts.merge(uid + "\t" + phrase + "\t" + url, 1L, Long::sum);
        }
        counts.merge("999999\ttail\ttail_url", 1L, Long::sum);
        return longCountsToStrings(counts);
    }

    private static HashMap<String, String> buildOomDenseOracle() {
        final HashMap<String, Long> counts = new HashMap<>();
        for (long x = 1; x <= 32_000; x++) {
            counts.merge("42\t" + rpad("oom_dense_" + (x % 300), 320, 'o'), 1L, Long::sum);
        }
        return longCountsToStrings(counts);
    }

    private static String buildOrderedQ17Expected(HashMap<String, Long> sparseCounts) {
        final List<Map.Entry<String, Long>> entries = new ArrayList<>(sparseCounts.entrySet());
        entries.sort((a, b) -> {
            int cmp = Long.compare(b.getValue(), a.getValue());
            if (cmp != 0) {
                return cmp;
            }
            final String ka = a.getKey();
            final String kb = b.getKey();
            final int tabA = ka.indexOf('\t');
            final int tabB = kb.indexOf('\t');
            cmp = Long.compare(Long.parseLong(ka, 0, tabA, 10), Long.parseLong(kb, 0, tabB, 10));
            if (cmp != 0) {
                return cmp;
            }
            return ka.substring(tabA + 1).compareTo(kb.substring(tabB + 1));
        });
        final StringSink sink = new StringSink();
        sink.put("UserID\tSearchPhrase\tc\n");
        for (int i = 0; i < 10 && i < entries.size(); i++) {
            final Map.Entry<String, Long> e = entries.get(i);
            sink.put(e.getKey()).put('\t').put(e.getValue()).put('\n');
        }
        return sink.toString();
    }

    private static HashMap<String, Long> buildSparseCounts() {
        final HashMap<String, Long> counts = new HashMap<>();
        for (long x = 1; x <= 48_000; x++) {
            final long uid = (x * 6364136223846793005L + 1442695040888963407L) % 4_000;
            final String phrase = rpad("sparse_phrase_" + (x % 2_000), 256, 's');
            counts.merge(uid + "\t" + phrase, 1L, Long::sum);
        }
        return counts;
    }

    private static HashMap<String, String> buildTransitionOracle() {
        final HashMap<String, long[]> agg = new HashMap<>();
        for (long x = 1; x <= 40_000; x++) {
            final long uid = x <= 500 ? (x % 10) : (x <= 8_000 ? 100_000L + x : (x % 10));
            final String phrase = x <= 500
                    ? rpad("tr_seed_" + (x % 10), 384, 't')
                    : (x <= 8_000 ? rpad("tr_miss_" + x, 384, 'm') : rpad("tr_seed_" + (x % 10), 384, 't'));
            final long[] st = agg.computeIfAbsent(uid + "\t" + phrase, _ -> new long[2]);
            st[0]++;
            st[1] += 384L;
        }
        final long[] tail = agg.computeIfAbsent("999999\ttail", _ -> new long[2]);
        tail[0]++;
        tail[1] += 8L;
        final HashMap<String, String> out = new HashMap<>(agg.size() * 2);
        for (Map.Entry<String, long[]> e : agg.entrySet()) {
            final long[] st = e.getValue();
            out.put(e.getKey(), st[0] + "\t" + st[1]);
        }
        return out;
    }

    private static HashMap<String, String> buildTypeCastOracle() {
        final HashMap<String, Long> counts = new HashMap<>();
        for (long x = 1; x <= 16_000; x++) {
            counts.merge((x % 2_000) + "\t" + rpad("cast_phrase_" + (x % 500), 160, 'c'), 1L, Long::sum);
        }
        for (long x = 1; x <= 8_000; x++) {
            counts.merge((100_000L + (x % 2_000)) + "\t" + rpad("cast_p3_" + (x % 500), 160, 'k'), 1L, Long::sum);
        }
        return longCountsToStrings(counts);
    }

    private static HashMap<String, String> longCountsToStrings(HashMap<String, Long> counts) {
        final HashMap<String, String> out = new HashMap<>(counts.size() * 2);
        for (Map.Entry<String, Long> e : counts.entrySet()) {
            out.put(e.getKey(), Long.toString(e.getValue()));
        }
        return out;
    }

    private static String rpad(String s, int targetLen, char pad) {
        if (s.length() >= targetLen) {
            return s.substring(0, targetLen);
        }
        final StringBuilder sb = new StringBuilder(targetLen);
        sb.append(s);
        for (int i = s.length(); i < targetLen; i++) {
            sb.append(pad);
        }
        return sb.toString();
    }

    private static void exportParquet(
            CairoEngine engine,
            String tableName,
            String fileName,
            long rowGroupSize,
            long dataPageSize,
            int compression,
            int parquetVersion
    ) {
        final int level = compression == ParquetCompression.COMPRESSION_ZSTD ? 1 : 0;
        try (
                Path outPath = new Path().of(root).concat(fileName);
                TableReader reader = engine.getReader(tableName);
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
                    parquetVersion,
                    0.0
            );
        }
    }

    private static void formatColumns(Record record, RecordMetadata meta, int from, int to, StringSink sink) {
        sink.clear();
        for (int i = from; i < to; i++) {
            if (i > from) {
                sink.put('\t');
            }
            CursorPrinter.printColumn(record, meta, i, sink, false, false, "<NULL>");
        }
    }

    private static PlanAnalysis measureMetrics(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            int keyColumnCount,
            int expectedRowCount,
            HashMap<String, String> oracle
    ) throws Exception {
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            verifyCursorPass(cursor, factory.getMetadata(), keyColumnCount, expectedRowCount, oracle, sql);
            return metrics.metrics();
        } finally {
            assertZeroTrackedMemory(context);
        }
    }

    private static void printCursor(RecordCursor cursor, RecordMetadata meta, StringSink out) {
        CursorPrinter.println(meta, out);
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            TestUtils.println(record, meta, out);
        }
    }

    private static void verifyCursorPass(
            RecordCursor cursor,
            RecordMetadata meta,
            int keyColumnCount,
            int expectedRowCount,
            HashMap<String, String> oracle,
            String label
    ) {
        final HashSet<String> seenKeys = new HashSet<>();
        final StringSink keySink = new StringSink();
        final StringSink valSink = new StringSink();
        final Record record = cursor.getRecord();
        int rows = 0;
        while (cursor.hasNext()) {
            formatColumns(record, meta, 0, keyColumnCount, keySink);
            formatColumns(record, meta, keyColumnCount, meta.getColumnCount(), valSink);
            final String key = keySink.toString();
            final String val = valSink.toString();
            Assert.assertTrue(label + ": duplicate group key emitted: " + key, seenKeys.add(key));
            final String expectedVal = oracle.get(key);
            Assert.assertNotNull(label + ": emitted unknown group key: " + key, expectedVal);
            Assert.assertEquals(label + ": aggregate mismatch for key=" + key, expectedVal, val);
            rows++;
        }
        Assert.assertEquals(label + ": row count mismatch", expectedRowCount, rows);
    }
}
