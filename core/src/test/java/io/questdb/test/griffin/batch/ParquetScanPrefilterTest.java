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

import java.util.HashMap;
import java.util.HashSet;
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
                final HashMap<String, String> disjointRef = buildFullGroupOracle(compiler, context, disjointBase, 2);
                final HashMap<String, String> sparseRef = buildFullGroupOracle(compiler, context, sparseBase, 2);
                final HashMap<String, String> denseRef = buildFullGroupOracle(compiler, context, denseBase, 2);

                final String orderedQ17 = "SELECT UserID, SearchPhrase, count(*) c FROM pq_sparse "
                        + "GROUP BY UserID, SearchPhrase ORDER BY c DESC, UserID ASC, SearchPhrase ASC LIMIT 10";

                for (ScanReadMode mode : ALL_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode.getName());
                    assertUnorderedMatchesOracle(compiler, context, disjointBase + " LIMIT 10", 2, 10, disjointRef);
                    assertUnorderedMatchesOracle(compiler, context, sparseBase + " LIMIT 10", 2, 10, sparseRef);
                    assertUnorderedMatchesOracle(compiler, context, denseBase + " LIMIT 10", 2, 10, denseRef);
                    assertExactMatchesLegacy(compiler, context, orderedQ17);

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
                final HashMap<String, String> multiRef = buildFullGroupOracle(compiler, context, multiBase, 2);
                final HashMap<String, String> singleRef = buildFullGroupOracle(compiler, context, singleBase, 2);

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
                final HashMap<String, String> colTopRef = buildFullGroupOracle(compiler, context, colTopBase, 2);
                final HashMap<String, String> typeCastRef = buildFullGroupOracle(compiler, context, typeCastBase, 2);
                final HashMap<String, String> mixedRef = buildFullGroupOracle(compiler, context, mixedBase, 2);
                final HashMap<String, String> oomDenseRef = buildFullGroupOracle(compiler, context, oomDenseBase, 2);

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

    private static void assertExactMatchesLegacy(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws SqlException {
        final StringSink legacyOut = new StringSink();
        context.setQueryEngine(QueryEngine.LEGACY);
        TestUtils.printSql(compiler, context, sql, legacyOut);

        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int run = 0; run < 2; run++) {
                final StringSink batchOut = new StringSink();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    printCursor(cursor, factory.getMetadata(), batchOut);
                    Assert.assertEquals(sql + " run=" + run, legacyOut.toString(), batchOut.toString());
                    cursor.toTop();
                    final StringSink toTopOut = new StringSink();
                    printCursor(cursor, factory.getMetadata(), toTopOut);
                    Assert.assertEquals(sql + " toTop run=" + run, legacyOut.toString(), toTopOut.toString());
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

    private static HashMap<String, String> buildFullGroupOracle(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            int keyColumnCount
    ) throws SqlException {
        final HashMap<String, String> map = new HashMap<>();
        context.setQueryEngine(QueryEngine.LEGACY);
        try (
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final RecordMetadata meta = factory.getMetadata();
            final Record record = cursor.getRecord();
            final StringSink keySink = new StringSink();
            final StringSink valSink = new StringSink();
            while (cursor.hasNext()) {
                formatColumns(record, meta, 0, keyColumnCount, keySink);
                formatColumns(record, meta, keyColumnCount, meta.getColumnCount(), valSink);
                final String prev = map.put(keySink.toString(), valSink.toString());
                Assert.assertNull("duplicate key in oracle: " + keySink, prev);
            }
        }
        return map;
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
