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

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ParquetWindowEncodeScheduler;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.InsertMethod;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.ParquetPartitionSink;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Exhaustive integration tests for zero-Rayon direct-to-Parquet bulk ingest
 * ({@link ParquetPartitionSink} + {@link ParquetWindowEncodeScheduler}) on indexed
 * {@code FORMAT PARQUET WAL} tables across all 4 index types ({@code BITMAP}, {@code POSTING},
 * {@code POSTING DELTA}, {@code POSTING EF}) and covering {@code INCLUDE (...)} sidecars.
 */
public class ParquetDirectSinkIndexedTest extends AbstractCairoTest {

    @Test
    public void testCancellationMidEncodeOnIndexedTableCleansUpWithoutLeaks() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            try {
                execute("""
                        CREATE TABLE cancel_idx_src AS (
                            SELECT
                                x AS id,
                                ('b_' || (x % 50))::SYMBOL AS sym_bmp,
                                ('e_' || (x % 50))::SYMBOL AS sym_ef,
                                ('vc_' || x)::VARCHAR AS vc,
                                (x * 1.5)::DOUBLE AS dval,
                                timestamp_sequence('2024-05-01T00:00:00.000000Z', 60_000_000L) AS ts
                            FROM long_sequence(4_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

                final SqlExecutionCircuitBreakerConfiguration cbConfig = configuration.getCircuitBreakerConfiguration();

                // 1. Mid-INSERT commit cancellation on an indexed covering table (0 committed rows, 0 leaks).
                execute("""
                        CREATE TABLE cancel_idx_dst (
                            id LONG,
                            sym_bmp SYMBOL INDEX,
                            sym_ef SYMBOL INDEX TYPE POSTING EF INCLUDE (id, vc, dval, ts),
                            vc VARCHAR,
                            dval DOUBLE,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""");

                final AtomicBoolean isArmed = new AtomicBoolean(false);
                final AtomicBoolean wasPolled = new AtomicBoolean(false);
                final NetworkSqlExecutionCircuitBreaker cancelBreaker = new NetworkSqlExecutionCircuitBreaker(engine, cbConfig) {
                    @Override
                    public boolean checkIfTripped() {
                        if (isArmed.get()) {
                            wasPolled.set(true);
                            return true;
                        }
                        return super.checkIfTripped();
                    }

                    @Override
                    public boolean isThreadSafe() {
                        return true;
                    }

                    @Override
                    public void statefulThrowExceptionIfTripped() {
                        if (wasPolled.get()) {
                            throw CairoException.queryCancelled();
                        }
                        super.statefulThrowExceptionIfTripped();
                    }

                    @Override
                    protected boolean testConnection(long fd) {
                        return false;
                    }
                };
                try (SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 1) {
                    @Override
                    public @org.jetbrains.annotations.NotNull SqlExecutionCircuitBreaker getCircuitBreaker() {
                        return cancelBreaker;
                    }
                }) {
                    cancelCtx.with(AllowAllSecurityContext.INSTANCE, null, null, 1, cancelBreaker);
                    cancelCtx.setQueryEngine(QueryEngine.BATCH);
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        final CompiledQuery cq = compiler.compile(
                                "INSERT INTO cancel_idx_dst SELECT * FROM cancel_idx_src",
                                cancelCtx
                        );
                        try (InsertOperation op = cq.popInsertOperation();
                             InsertMethod method = op.createMethod(cancelCtx)) {
                            Assert.assertEquals(4_000L, method.execute(cancelCtx));
                            isArmed.set(true);
                            try {
                                method.commit();
                                Assert.fail("expected cancellation inside indexed direct Parquet encode");
                            } catch (CairoException e) {
                                Assert.assertTrue(
                                        "expected cancellation/interruption: " + e.getMessage(),
                                        e.isCancellation() || e.isInterruption()
                                );
                            }
                        }
                    }
                } finally {
                    cancelBreaker.close();
                }

                Assert.assertTrue("circuit breaker must have been polled during encode", wasPolled.get());
                assertQuery("SELECT count() FROM cancel_idx_dst")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n0\n");
                assertZeroWalTransactions("cancel_idx_dst");
                assertNoStagingDirsUnderDbRoot();

                // 2. Subsequent un-cancelled direct insert into the exact same table succeeds cleanly.
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO cancel_idx_dst SELECT * FROM cancel_idx_src");
                assertZeroWalTransactions("cancel_idx_dst");
                assertNoStagingDirsUnderDbRoot();
                assertIndexedQueriesMatchNoIndex(
                        engine,
                        sqlExecutionContext,
                        "cancel_idx_dst",
                        "SELECT id, vc, dval, ts FROM cancel_idx_dst WHERE sym_ef = 'e_7' ORDER BY ts, id",
                        "Index Scan",
                        "covering index: sym_ef"
                );
            } finally {
                ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
            }
        });
    }

    @Test
    public void testFallbackDrainOnOverlappingPartitionAndWriterContention() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            try {
                execute("""
                        CREATE TABLE fb_idx_src AS (
                            SELECT
                                x AS id,
                                CASE WHEN x % 17 = 0 THEN NULL ELSE ('b_' || (x % 40)) END::SYMBOL AS sym_bmp,
                                ('p_' || (x % 40))::SYMBOL AS sym_post,
                                ('d_' || (x % 40))::SYMBOL AS sym_delta,
                                CASE WHEN x % 19 = 0 THEN NULL ELSE ('e_' || (x % 40)) END::SYMBOL AS sym_ef,
                                ('vc_' || x)::VARCHAR AS vc,
                                ('st_' || x)::STRING AS st,
                                (x * 0.25)::DOUBLE AS dval,
                                timestamp_sequence('2024-03-01T00:00:00.000000Z', 3_600_000_000L) AS ts
                            FROM long_sequence(200)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

                final String ddl = """
                        CREATE TABLE %s (
                            id LONG,
                            sym_bmp SYMBOL INDEX,
                            sym_post SYMBOL INDEX TYPE POSTING,
                            sym_delta SYMBOL INDEX TYPE POSTING DELTA INCLUDE (id, dval, ts),
                            sym_ef SYMBOL INDEX TYPE POSTING EF INCLUDE (id, vc, st, ts),
                            vc VARCHAR,
                            st STRING,
                            dval DOUBLE,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""";

                // 1. Overlapping existing partition triggers mid-stream WAL fallback on indexed table.
                execute(String.format(ddl, "fb_ov_ref"));
                execute(String.format(ddl, "fb_ov_dir"));
                final String seed = "INSERT INTO %s VALUES (900_001L, 'seed_b', 'seed_p', 'seed_d', 'seed_e', 'seed_vc', 'seed_st', 99.5, '2024-03-03T12:00:00.000000Z')";
                execute(String.format(seed, "fb_ov_ref"));
                execute(String.format(seed, "fb_ov_dir"));
                drainWalQueue();

                executeWithDirectSinkDisabled("INSERT INTO fb_ov_ref SELECT * FROM fb_idx_src");
                drainWalQueue();
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO fb_ov_dir SELECT * FROM fb_idx_src");
                drainWalQueue();

                assertNoStagingDirsUnderDbRoot();
                assertTableParity("fb_ov_ref", "fb_ov_dir");
                assertIndexedQueriesMatchNoIndex(
                        engine,
                        sqlExecutionContext,
                        "fb_ov_dir",
                        "SELECT id, dval, ts FROM fb_ov_dir WHERE sym_delta = 'd_9' ORDER BY ts, id",
                        "Index Scan",
                        "covering index: sym_delta"
                );
                assertIndexedQueriesMatchNoIndex(
                        engine,
                        sqlExecutionContext,
                        "fb_ov_dir",
                        "SELECT id, vc, st, ts FROM fb_ov_dir WHERE sym_ef = 'e_9' ORDER BY ts, id",
                        "Index Scan",
                        "covering index: sym_ef"
                );

                // 2. Post-stage publish decline (concurrent WAL write injected after staging) drains cleanly.
                execute(String.format(ddl, "fb_cont_dir"));
                final AtomicBoolean injected = new AtomicBoolean(false);
                ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(() -> {
                    if (injected.compareAndSet(false, true)) {
                        final TableToken tok = engine.verifyTableName("fb_cont_dir");
                        try (TableWriterAPI ww = engine.getWalWriter(tok)) {
                            final TableWriter.Row row = ww.newRow(1_709_467_200_000_000L); // 2024-03-03T12:00:00Z
                            row.putLong(0, 900_001L);
                            row.putSym(1, "seed_b");
                            row.putSym(2, "seed_p");
                            row.putSym(3, "seed_d");
                            row.putSym(4, "seed_e");
                            row.putVarchar(5, new Utf8String("seed_vc"));
                            row.putStr(6, "seed_st");
                            row.putDouble(7, 99.5);
                            row.append();
                            ww.commit();
                        }
                    }
                });
                try {
                    executeWithEngine(QueryEngine.BATCH, "INSERT INTO fb_cont_dir SELECT * FROM fb_idx_src");
                } finally {
                    ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(null);
                }
                drainWalQueue();

                Assert.assertTrue("afterStageBeforePublishHook must have fired", injected.get());
                assertNoStagingDirsUnderDbRoot();
                assertTableParity("fb_ov_ref", "fb_cont_dir");
                assertIndexedQueriesMatchNoIndex(
                        engine,
                        sqlExecutionContext,
                        "fb_cont_dir",
                        "SELECT id, vc, st, ts FROM fb_cont_dir WHERE sym_ef = 'seed_e' ORDER BY ts, id",
                        "Index Scan",
                        "covering index: sym_ef"
                );
            } finally {
                ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(null);
                ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
            }
        });
    }

    @Test
    public void testMode1InRamAllIndexTypesAndCoveringFourWorkers() throws Exception {
        // 4-worker FIBER_HOST TestWorkerPool: exercises BOTH 1 <= P < W (1-partition 16-col)
        // AND P >= W (8-day multi-partition) parallel schedules on QueryFiberParallelRunner!
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            final TestWorkerPool pool = new TestWorkerPool("pq-m1-4w", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            final CairoConfiguration poolCfg = new DefaultTestCairoConfiguration(temp.newFolder("pq_m1_4w_" + System.nanoTime()).getAbsolutePath());
            try {
                TestUtils.execute(
                        pool,
                        (eng, comp, ctx) -> runMode1InRamIndexedSuite(eng, ctx, "p4"),
                        poolCfg,
                        LOG
                );
            } finally {
                ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
            }
        });
    }

    @Test
    public void testMode1InRamAllIndexTypesAndCoveringSerial() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            try {
                runMode1InRamIndexedSuite(engine, sqlExecutionContext, "s0");
            } finally {
                ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
            }
        });
    }

    @Test
    public void testMode2OrderedStreamingWithAllIndexTypesAndCoveringFourWorkers() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            ParquetPartitionSink.setSpillThresholdBytesForTesting(64L * 1024L);
            final TestWorkerPool pool = new TestWorkerPool("pq-m2-4w", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            final CairoConfiguration poolCfg = new DefaultTestCairoConfiguration(temp.newFolder("pq_m2_4w_" + System.nanoTime()).getAbsolutePath());
            try {
                TestUtils.execute(
                        pool,
                        (eng, comp, ctx) -> runMode2StreamingIndexedSuite(eng, ctx, "m2_4w"),
                        poolCfg,
                        LOG
                );
            } finally {
                ParquetPartitionSink.setSpillThresholdBytesForTesting(-1L);
                ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
            }
        });
    }

    @Test
    public void testMode2OrderedStreamingWithAllIndexTypesAndCoveringSerial() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            ParquetPartitionSink.setSpillThresholdBytesForTesting(64L * 1024L);
            try {
                runMode2StreamingIndexedSuite(engine, sqlExecutionContext, "m2_0w");
            } finally {
                ParquetPartitionSink.setSpillThresholdBytesForTesting(-1L);
                ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
            }
        });
    }

    @Test
    public void testMode3SpilledWithAllIndexTypesAndCoveringFourWorkers() throws Exception {
        // 4-worker FIBER_HOST TestWorkerPool: tests BOTH 1-partition spilled (1 <= P < W)
        // AND 4-partition spilled (P >= W) on QueryFiberParallelRunner!
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            ParquetPartitionSink.setSpillThresholdBytesForTesting(64L * 1024L);
            final TestWorkerPool pool = new TestWorkerPool("pq-m3-4w", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            final CairoConfiguration poolCfg = new DefaultTestCairoConfiguration(temp.newFolder("pq_m3_4w_" + System.nanoTime()).getAbsolutePath());
            try {
                TestUtils.execute(
                        pool,
                        (eng, comp, ctx) -> runMode3SpilledIndexedSuite(eng, ctx, "m3_4w", false),
                        poolCfg,
                        LOG
                );
            } finally {
                ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(null);
                ParquetPartitionSink.setSpillThresholdBytesForTesting(-1L);
                ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
            }
        });
    }

    @Test
    public void testMode3SpilledWithAllIndexTypesCoveringAndFallbackDrainSerial() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            ParquetPartitionSink.setSpillThresholdBytesForTesting(64L * 1024L);
            try {
                runMode3SpilledIndexedSuite(engine, sqlExecutionContext, "m3_0w", true);
            } finally {
                ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(null);
                ParquetPartitionSink.setSpillThresholdBytesForTesting(-1L);
                ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
            }
        });
    }

    @Test
    public void testParquetWindowEncodeSchedulerComputeWindowRgs() {
        // Serial or degenerate inputs always yield 1.
        Assert.assertEquals(1, ParquetWindowEncodeScheduler.computeWindowRgs(1, 4, 1_000_000L, 100_000L, 64L * 1024L * 1024L));
        Assert.assertEquals(1, ParquetWindowEncodeScheduler.computeWindowRgs(0, 4, 1_000_000L, 100_000L, 64L * 1024L * 1024L));
        Assert.assertEquals(1, ParquetWindowEncodeScheduler.computeWindowRgs(8, 0, 1_000_000L, 100_000L, 64L * 1024L * 1024L));
        Assert.assertEquals(1, ParquetWindowEncodeScheduler.computeWindowRgs(8, 4, 0L, 100_000L, 64L * 1024L * 1024L));

        // Single row group or wide table (colCount >= effectiveWorkers) yields 1.
        Assert.assertEquals(1, ParquetWindowEncodeScheduler.computeWindowRgs(8, 4, 50_000L, 100_000L, 64L * 1024L * 1024L));
        Assert.assertEquals(1, ParquetWindowEncodeScheduler.computeWindowRgs(8, 8, 1_000_000L, 100_000L, 64L * 1024L * 1024L));
        Assert.assertEquals(1, ParquetWindowEncodeScheduler.computeWindowRgs(8, 16, 1_000_000L, 100_000L, 64L * 1024L * 1024L));

        // Narrow table with multiple RGs scales to ceil(W / C).
        Assert.assertEquals(4, ParquetWindowEncodeScheduler.computeWindowRgs(16, 4, 1_000_000L, 100_000L, 64L * 1024L * 1024L));
        Assert.assertEquals(3, ParquetWindowEncodeScheduler.computeWindowRgs(10, 4, 1_000_000L, 100_000L, 64L * 1024L * 1024L));

        // Capped by totalRgs and hard cap of 16.
        Assert.assertEquals(2, ParquetWindowEncodeScheduler.computeWindowRgs(16, 4, 150_000L, 100_000L, 64L * 1024L * 1024L));
        Assert.assertEquals(16, ParquetWindowEncodeScheduler.computeWindowRgs(64, 1, 10_000_000L, 100_000L, 1024L * 1024L * 1024L));

        // Capped by maxWindowBytes (100_000 * 4 * 8 = 3.2 MB/RG -> 6.4 MB allows 2 RGs).
        Assert.assertEquals(2, ParquetWindowEncodeScheduler.computeWindowRgs(16, 4, 1_000_000L, 100_000L, 6_400_000L));
        Assert.assertEquals(1, ParquetWindowEncodeScheduler.computeWindowRgs(16, 4, 1_000_000L, 100_000L, 1_000_000L));

        // Overflow-safe with huge rowGroupSize / rowCount.
        Assert.assertEquals(1, ParquetWindowEncodeScheduler.computeWindowRgs(16, 4, Long.MAX_VALUE, Long.MAX_VALUE / 4L, 64L * 1024L * 1024L));
    }

    @Test
    public void testSchemaEvolutionAddRenameAlterIndexAndDroppedColumnFallback() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            try {
                // 1. Create empty FORMAT PARQUET WAL table, then ADD COLUMN, ALTER COLUMN ADD INDEX,
                //    and RENAME BOTH indexed and covered columns so columnNameTxn >= 0!
                execute("CREATE TABLE evo_idx (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                execute("ALTER TABLE evo_idx ADD COLUMN v_cov VARCHAR");
                execute("ALTER TABLE evo_idx ADD COLUMN s_idx SYMBOL");
                execute("ALTER TABLE evo_idx ALTER COLUMN s_idx ADD INDEX TYPE POSTING EF INCLUDE (id, v_cov, ts)");
                execute("ALTER TABLE evo_idx RENAME COLUMN v_cov TO v_ren");
                execute("ALTER TABLE evo_idx RENAME COLUMN s_idx TO s_ren");
                drainWalQueue();

                final long seqTxnBefore = engine.getTableSequencerAPI()
                        .getTxnTracker(engine.verifyTableName("evo_idx"))
                        .getSeqTxn();

                execute("""
                        CREATE TABLE evo_src AS (
                            SELECT
                                x AS id,
                                timestamp_sequence('2024-09-01T00:00:00.000000Z', 1_800_000_000L) AS ts,
                                CASE WHEN x % 11 = 0 THEN NULL ELSE ('cov_' || x) END::VARCHAR AS v_ren,
                                CASE WHEN x % 13 = 0 THEN NULL ELSE ('key_' || (x % 50)) END::SYMBOL AS s_ren
                            FROM long_sequence(1_200)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

                // Bulk INSERT must stay on the direct Parquet path (seqTxn unchanged!).
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO evo_idx SELECT id, ts, v_ren, s_ren FROM evo_src");
                final long seqTxnAfter = engine.getTableSequencerAPI()
                        .getTxnTracker(engine.verifyTableName("evo_idx"))
                        .getSeqTxn();
                Assert.assertEquals("ADD/RENAME/ADD INDEX table must take direct Parquet path without WAL txn", seqTxnBefore, seqTxnAfter);
                assertAllPartitionsParquet("evo_idx", 25);
                assertNoStagingDirsUnderDbRoot();

                assertIndexedQueriesMatchNoIndex(
                        engine,
                        sqlExecutionContext,
                        "evo_idx",
                        "SELECT id, v_ren, ts FROM evo_idx WHERE s_ren = 'key_7' ORDER BY ts, id",
                        "Index Scan",
                        "covering index: s_ren"
                );
                assertIndexedQueriesMatchNoIndex(
                        engine,
                        sqlExecutionContext,
                        "evo_idx",
                        "SELECT id, v_ren, ts FROM evo_idx WHERE s_ren IS NULL ORDER BY ts, id",
                        "Index Scan",
                        "covering index: s_ren"
                );

                // Verify persistence across full engine restart/reopen with non-default columnNameTxn!
                final String expectedBeforeRestart = dumpBatchQuery("SELECT id, v_ren, ts FROM evo_idx WHERE s_ren = 'key_19' ORDER BY ts, id");
                engine.releaseAllWriters();
                engine.releaseAllWalWriters();
                engine.releaseAllReaders();
                engine.releaseInactive();
                try (CairoEngine reopened = new CairoEngine(configuration);
                     SqlExecutionContextImpl reopenCtx = new SqlExecutionContextImpl(reopened, 1)) {
                    reopenCtx.with(AllowAllSecurityContext.INSTANCE);
                    reopenCtx.setQueryEngine(QueryEngine.BATCH);
                    TestUtils.assertEquals(
                            expectedBeforeRestart,
                            dumpQuery(reopened, reopenCtx, "SELECT id, v_ren, ts FROM evo_idx WHERE s_ren = 'key_19' ORDER BY ts, id")
                    );
                    assertIndexedQueriesMatchNoIndex(
                            reopened,
                            reopenCtx,
                            "evo_idx",
                            "SELECT id, v_ren, ts FROM evo_idx WHERE s_ren = 'key_19' ORDER BY ts, id",
                            "Index Scan",
                            "covering index: s_ren"
                    );
                }

                // 2. DROP COLUMN (tombstoned -1 covering slot): direct sink cleanly falls back to WAL
                //    and preserves exact rows & working index queries!
                execute("ALTER TABLE evo_idx DROP COLUMN v_ren");
                drainWalQueue();
                execute("""
                        CREATE TABLE evo_src_drop AS (
                            SELECT
                                (10_000L + x) AS id,
                                timestamp_sequence('2024-10-01T00:00:00.000000Z', 3_600_000_000L) AS ts,
                                ('key_' || (x % 50))::SYMBOL AS s_ren
                            FROM long_sequence(200)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO evo_idx SELECT id, ts, s_ren FROM evo_src_drop");
                drainWalQueue();
                assertNoStagingDirsUnderDbRoot();

                assertIndexedQueriesMatchNoIndex(
                        engine,
                        sqlExecutionContext,
                        "evo_idx",
                        "SELECT id, ts FROM evo_idx WHERE s_ren = 'key_7' ORDER BY ts, id",
                        "Index Scan",
                        "covering index: s_ren"
                );
            } finally {
                ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
            }
        });
    }

    @Test
    public void testSyncCommitModeFsyncsIndexFilesAndEngineRestartPersistence() throws Exception {
        final LongList trackedFds = new LongList();
        final ObjList<String> trackedNames = new ObjList<>();
        final ObjList<String> fsyncedFiles = new ObjList<>();
        final FilesFacade recordingFf = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                synchronized (this) {
                    for (int i = trackedFds.size() - 1; i >= 0; i--) {
                        if (trackedFds.getQuick(i) == fd) {
                            trackedFds.removeIndex(i);
                            trackedNames.remove(i);
                            break;
                        }
                    }
                }
                return super.close(fd);
            }

            @Override
            public void fsyncAndClose(long fd) {
                String name = null;
                synchronized (this) {
                    for (int i = trackedFds.size() - 1; i >= 0; i--) {
                        if (trackedFds.getQuick(i) == fd) {
                            name = trackedNames.getQuick(i);
                            trackedFds.removeIndex(i);
                            trackedNames.remove(i);
                            break;
                        }
                    }
                }
                if (name != null) {
                    synchronized (fsyncedFiles) {
                        fsyncedFiles.add(name);
                    }
                }
                super.fsyncAndClose(fd);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                final long fd = super.openRONoCache(name);
                if (fd >= 0) {
                    synchronized (this) {
                        trackedFds.add(fd);
                        trackedNames.add(Utf8s.stringFromUtf8Bytes(name.ptr(), name.ptr() + name.size()));
                    }
                }
                return fd;
            }

            @Override
            public long openRWExisting(LPSZ name) {
                final long fd = super.openRWExisting(name);
                if (fd >= 0) {
                    synchronized (this) {
                        trackedFds.add(fd);
                        trackedNames.add(Utf8s.stringFromUtf8Bytes(name.ptr(), name.ptr() + name.size()));
                    }
                }
                return fd;
            }
        };

        final File syncRoot = temp.newFolder("pq_sync_idx_" + System.nanoTime());
        final DefaultTestCairoConfiguration syncCfg = new DefaultTestCairoConfiguration(syncRoot.getAbsolutePath()) {
            @Override
            public int getCommitMode() {
                return CommitMode.SYNC;
            }

            @Override
            public FilesFacade getFilesFacade() {
                return recordingFf;
            }
        };

        TestUtils.assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            final String expectedEf;
            final String expectedBmp;
            try {
                try (CairoEngine syncEngine = new CairoEngine(syncCfg);
                     SqlExecutionContextImpl syncCtx = new SqlExecutionContextImpl(syncEngine, 1)) {
                    syncCtx.with(AllowAllSecurityContext.INSTANCE);
                    syncEngine.execute("""
                            CREATE TABLE sync_src AS (
                                SELECT
                                    x AS id,
                                    ('b_' || (x % 40))::SYMBOL AS sym_bmp,
                                    ('e_' || (x % 40))::SYMBOL AS sym_ef,
                                    ('vc_' || x)::VARCHAR AS vc,
                                    timestamp_sequence('2024-11-01T00:00:00.000000Z', 60_000_000L) AS ts
                                FROM long_sequence(500)
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", syncCtx);
                    syncEngine.execute("""
                            CREATE TABLE sync_idx (
                                id LONG,
                                sym_bmp SYMBOL INDEX,
                                sym_ef SYMBOL INDEX TYPE POSTING EF INCLUDE (id, vc, ts),
                                vc VARCHAR,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""", syncCtx);

                    synchronized (fsyncedFiles) {
                        fsyncedFiles.clear();
                    }

                    executeBatch(syncEngine, syncCtx, "INSERT INTO sync_idx SELECT * FROM sync_src");
                    assertZeroWalTransactions(syncEngine, syncCtx, "sync_idx");
                    assertAllPartitionsParquet(syncEngine, syncCtx, "sync_idx", 1);
                    assertNoStagingDirsUnderDbRoot(syncCfg);

                    // Verify value/sidecar-before-key and data.parquet-before-_pm fsync ordering in staging dir!
                    int idxBmpV = -1;
                    int idxBmpK = -1;
                    int idxPostPv = -1;
                    int idxPostPc = -1;
                    int idxPostPci = -1;
                    int idxPostPk = -1;
                    int idxDataPq = -1;
                    int idxPm = -1;
                    synchronized (fsyncedFiles) {
                        for (int i = 0, n = fsyncedFiles.size(); i < n; i++) {
                            final String p = fsyncedFiles.getQuick(i);
                            if (!p.contains(".pq_direct_")) {
                                continue;
                            }
                            if (p.endsWith("sym_bmp.v")) {
                                idxBmpV = i;
                            } else if (p.endsWith("sym_bmp.k")) {
                                idxBmpK = i;
                            } else if (p.contains("sym_ef.pv.")) {
                                idxPostPv = i;
                            } else if (p.contains("sym_ef.pc") && !p.endsWith(".pci")) {
                                idxPostPc = i;
                            } else if (p.endsWith("sym_ef.pci")) {
                                idxPostPci = i;
                            } else if (p.endsWith("sym_ef.pk")) {
                                idxPostPk = i;
                            } else if (p.endsWith("data.parquet")) {
                                idxDataPq = i;
                            } else if (p.endsWith("_pm")) {
                                idxPm = i;
                            }
                        }
                    }
                    Assert.assertTrue("expected sym_bmp.v before sym_bmp.k; fsyncedFiles=" + fsyncedFiles, idxBmpV >= 0 && idxBmpK > idxBmpV);
                    Assert.assertTrue("expected sym_ef.pv.* before sym_ef.pk", idxPostPv >= 0 && idxPostPk > idxPostPv);
                    Assert.assertTrue("expected sym_ef.pc* before sym_ef.pk", idxPostPc >= 0 && idxPostPk > idxPostPc);
                    Assert.assertTrue("expected sym_ef.pci before sym_ef.pk", idxPostPci >= 0 && idxPostPk > idxPostPci);
                    Assert.assertTrue("expected data.parquet before _pm", idxDataPq >= 0 && idxPm > idxDataPq);

                    expectedEf = dumpBatchQuery(syncEngine, syncCtx, "SELECT id, vc, ts FROM sync_idx WHERE sym_ef = 'e_11' ORDER BY ts, id");
                    expectedBmp = dumpBatchQuery(syncEngine, syncCtx, "SELECT id, sym_bmp FROM sync_idx WHERE sym_bmp = 'b_11' ORDER BY ts, id");
                }

                // Cold-restart fresh CairoEngine from disk and confirm all indexed & covering reads match exact values.
                try (CairoEngine reopened = new CairoEngine(syncCfg);
                     SqlExecutionContextImpl reopenCtx = new SqlExecutionContextImpl(reopened, 1)) {
                    reopenCtx.with(AllowAllSecurityContext.INSTANCE);
                    reopenCtx.setQueryEngine(QueryEngine.BATCH);
                    TestUtils.assertEquals(
                            expectedEf,
                            dumpQuery(reopened, reopenCtx, "SELECT id, vc, ts FROM sync_idx WHERE sym_ef = 'e_11' ORDER BY ts, id")
                    );
                    TestUtils.assertEquals(
                            expectedBmp,
                            dumpQuery(reopened, reopenCtx, "SELECT id, sym_bmp FROM sync_idx WHERE sym_bmp = 'b_11' ORDER BY ts, id")
                    );
                }
            } finally {
                ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
            }
        });
    }

    private static void assertAllPartitionsParquet(
            CairoEngine eng,
            SqlExecutionContext ctx,
            String tableName,
            int expectedPartitionCount
    ) throws SqlException {
        final String dump = dumpBatchQuery(
                eng,
                ctx,
                "SELECT count() AS total, sum(CASE WHEN isParquet THEN 1 ELSE 0 END) AS pq FROM table_partitions('" + tableName + "')"
        );
        TestUtils.assertEquals("total\tpq\n" + expectedPartitionCount + "\t" + expectedPartitionCount + "\n", dump);
    }

    private static void assertIndexedQueriesMatchNoIndex(
            CairoEngine eng,
            SqlExecutionContext ctx,
            String tableName,
            String sql,
            String... expectedPlanSubstrings
    ) throws SqlException {
        final String plan = dumpBatchQuery(eng, ctx, "EXPLAIN " + sql);
        for (String token : expectedPlanSubstrings) {
            TestUtils.assertContains(
                    "expected plan for [" + sql + "] on " + tableName + " to contain '" + token + "'",
                    plan,
                    token
            );
        }
        final String noIndexSql = sql.replaceFirst("(?i)^SELECT ", "SELECT /*+ no_index */ ");
        final String expected = dumpBatchQuery(eng, ctx, noIndexSql);
        final String actual = dumpBatchQuery(eng, ctx, sql);
        TestUtils.assertEquals("index vs no_index mismatch for [" + sql + "]", expected, actual);
    }

    private static void assertNoStagingDirsUnderDbRoot(CairoConfiguration cfg) {
        final File dbRoot = new File(cfg.getDbRoot());
        final File[] tableDirs = dbRoot.listFiles();
        if (tableDirs == null) {
            return;
        }
        for (File tableDir : tableDirs) {
            if (!tableDir.isDirectory()) {
                continue;
            }
            final File[] children = tableDir.listFiles();
            if (children == null) {
                continue;
            }
            for (File child : children) {
                Assert.assertFalse(
                        "orphan staging directory left behind: " + child.getAbsolutePath(),
                        child.getName().startsWith(".pq_direct_")
                );
            }
        }
    }

    private static void assertZeroWalTransactions(
            CairoEngine eng,
            SqlExecutionContext ctx,
            String tableName
    ) throws SqlException {
        final String dump = dumpBatchQuery(
                eng,
                ctx,
                "SELECT suspended, sequencerTxn, writerTxn, bufferedTxnSize FROM wal_tables() WHERE name = '" + tableName + "'"
        );
        TestUtils.assertEquals(
                "suspended\tsequencerTxn\twriterTxn\tbufferedTxnSize\nfalse\t0\t0\t0\n",
                dump
        );
        final String txns = dumpBatchQuery(eng, ctx, "SELECT count() FROM wal_transactions('" + tableName + "')");
        TestUtils.assertEquals("count\n0\n", txns);
    }

    private static String dumpBatchQuery(CairoEngine eng, SqlExecutionContext ctx, String sql) throws SqlException {
        final QueryEngine prev = ctx.getQueryEngine();
        ctx.setQueryEngine(QueryEngine.BATCH);
        try {
            return dumpQuery(eng, ctx, sql);
        } finally {
            ctx.setQueryEngine(prev);
        }
    }

    private static String dumpQuery(CairoEngine eng, SqlExecutionContext ctx, String sql) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursorFactory factory = eng.select(sql, ctx);
             RecordCursor cursor = factory.getCursor(ctx)) {
            final RecordMetadata metadata = factory.getMetadata();
            CursorPrinter.println(metadata, sink);
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                CursorPrinter.println(record, metadata, sink);
            }
        }
        return sink.toString();
    }

    private static void executeBatch(CairoEngine eng, SqlExecutionContext ctx, String sql) throws SqlException {
        final QueryEngine prev = ctx.getQueryEngine();
        ctx.setQueryEngine(QueryEngine.BATCH);
        try {
            eng.execute(sql, ctx);
        } finally {
            ctx.setQueryEngine(prev);
        }
    }

    private static void executeWithDirectSinkDisabled(
            CairoEngine eng,
            SqlExecutionContext ctx,
            String sql
    ) throws SqlException {
        final boolean prevEnabled = ParquetPartitionSink.isEnabled();
        ParquetPartitionSink.setEnabledForTesting(false);
        try {
            executeBatch(eng, ctx, sql);
        } finally {
            ParquetPartitionSink.setEnabledForTesting(prevEnabled);
        }
    }

    private static void runMode1InRamIndexedSuite(
            CairoEngine eng,
            SqlExecutionContext ctx,
            String tag
    ) throws SqlException {
        // A. Single-partition 16-column table (exercises 1 <= P < W parallel sort/remap/encode/index overlap).
        final String src1 = "m1_1p_src_" + tag;
        final String ref1 = "m1_1p_ref_" + tag;
        final String dst1 = "m1_1p_dst_" + tag;
        final String ctas1 = "m1_1p_ctas_" + tag;

        eng.execute(String.format("""
                CREATE TABLE %s AS (
                    SELECT
                        x AS id,
                        CASE WHEN x %% 31 = 0 THEN NULL ELSE ('b_' || (x %% 50)) END::SYMBOL AS sym_bmp,
                        ('p_' || (x %% 50))::SYMBOL AS sym_post,
                        ('d_' || (x %% 50))::SYMBOL AS sym_delta,
                        CASE WHEN x %% 29 = 0 THEN NULL ELSE ('e_' || (x %% 50)) END::SYMBOL AS sym_ef,
                        ('cov_s_' || (x %% 12))::SYMBOL AS cov_sym,
                        (x * 3)::INT AS c_int,
                        (x * 7L) AS c_long,
                        (x * 0.25)::DOUBLE AS c_dbl,
                        cast(x * 0.5 as FLOAT) AS c_flt,
                        (x %% 2 = 0) AS c_bool,
                        CASE WHEN x %% 13 = 0 THEN NULL ELSE ('vc_utf8_' || x) END::VARCHAR AS c_vc,
                        CASE WHEN x %% 17 = 0 THEN NULL ELSE ('str_' || x) END::STRING AS c_str,
                        CASE WHEN x %% 19 = 0 THEN NULL ELSE rnd_bin(4, 12, 0) END AS c_bin,
                        (x * 100)::LONG AS c_extra,
                        dateadd('s', (6_000 - x)::INT, '2024-01-10T00:00:00.000000Z'::TIMESTAMP) AS ts
                    FROM long_sequence(5_000)
                )""", src1), ctx);

        final String ddl16 = """
                CREATE TABLE %s (
                    id LONG,
                    sym_bmp SYMBOL INDEX,
                    sym_post SYMBOL INDEX TYPE POSTING,
                    sym_delta SYMBOL INDEX TYPE POSTING DELTA INCLUDE (id, c_int, c_long, c_dbl, cov_sym, ts),
                    sym_ef SYMBOL INDEX TYPE POSTING EF INCLUDE (id, c_vc, c_str, c_bin, ts),
                    cov_sym SYMBOL,
                    c_int INT,
                    c_long LONG,
                    c_dbl DOUBLE,
                    c_flt FLOAT,
                    c_bool BOOLEAN,
                    c_vc VARCHAR,
                    c_str STRING,
                    c_bin BINARY,
                    c_extra LONG,
                    ts TIMESTAMP
                ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""";

        eng.execute(String.format(ddl16, ref1), ctx);
        eng.execute(String.format(ddl16, dst1), ctx);
        executeWithDirectSinkDisabled(eng, ctx, "INSERT INTO " + ref1 + " SELECT * FROM " + src1);
        drainWalQueue(eng);
        executeBatch(eng, ctx, "INSERT INTO " + dst1 + " SELECT * FROM " + src1);

        assertZeroWalTransactions(eng, ctx, dst1);
        assertAllPartitionsParquet(eng, ctx, dst1, 1);
        assertNoStagingDirsUnderDbRoot(eng.getConfiguration());
        TestUtils.assertEquals(
                dumpBatchQuery(eng, ctx, "SELECT * FROM " + ref1 + " ORDER BY ts, id"),
                dumpBatchQuery(eng, ctx, "SELECT * FROM " + dst1 + " ORDER BY ts, id")
        );

        // Verify ALL 4 index types + covering INCLUDE + NULL key + non-existent key.
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, dst1,
                "SELECT id, sym_bmp FROM " + dst1 + " WHERE sym_bmp = 'b_7' ORDER BY ts, id",
                "Index Scan", "keys: sym_bmp = 'b_7'"
        );
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, dst1,
                "SELECT id, sym_post FROM " + dst1 + " WHERE sym_post = 'p_13' ORDER BY ts, id",
                "Index Scan"
        );
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, dst1,
                "SELECT id, c_int, c_long, c_dbl, cov_sym, ts FROM " + dst1 + " WHERE sym_delta = 'd_19' ORDER BY ts, id",
                "Index Scan", "covering index: sym_delta"
        );
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, dst1,
                "SELECT id, c_vc, c_str, c_bin, ts FROM " + dst1 + " WHERE sym_ef = 'e_23' ORDER BY ts, id",
                "Index Scan", "covering index: sym_ef"
        );
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, dst1,
                "SELECT id, c_vc, ts FROM " + dst1 + " WHERE sym_ef IS NULL ORDER BY ts, id",
                "Index Scan", "covering index: sym_ef"
        );
        TestUtils.assertEquals(
                "count\n0\n",
                dumpBatchQuery(eng, ctx, "SELECT count() FROM " + dst1 + " WHERE sym_ef = 'no_such_sym'")
        );

        // CTAS with out-of-line INDEX(... TYPE POSTING EF) directly onto FORMAT PARQUET WAL!
        executeBatch(eng, ctx, String.format(
                "CREATE TABLE %s AS (SELECT id, sym_bmp, sym_post, sym_delta, sym_ef, c_vc, ts FROM %s), "
                        + "INDEX(sym_bmp), INDEX(sym_post TYPE POSTING), INDEX(sym_delta TYPE POSTING DELTA), INDEX(sym_ef TYPE POSTING EF) "
                        + "TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET",
                ctas1, src1
        ));
        assertZeroWalTransactions(eng, ctx, ctas1);
        assertAllPartitionsParquet(eng, ctx, ctas1, 1);
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, ctas1,
                "SELECT id, c_vc, ts FROM " + ctas1 + " WHERE sym_ef = 'e_5' ORDER BY ts, id",
                "Index Scan"
        );

        // B. 8-day multi-partition table (exercises P >= W partition fan-out with isInlineWorker == true!).
        final String src8 = "m1_8p_src_" + tag;
        final String ref8 = "m1_8p_ref_" + tag;
        final String dst8 = "m1_8p_dst_" + tag;
        eng.execute(String.format("""
                CREATE TABLE %s AS (
                    SELECT
                        x AS id,
                        ('b_' || (x %% 50))::SYMBOL AS sym_bmp,
                        ('p_' || (x %% 50))::SYMBOL AS sym_post,
                        ('d_' || (x %% 50))::SYMBOL AS sym_delta,
                        ('e_' || (x %% 50))::SYMBOL AS sym_ef,
                        ('vc_' || x)::VARCHAR AS c_vc,
                        (x * 1.25)::DOUBLE AS c_dbl,
                        dateadd('d', (x %% 8)::INT, '2024-02-01T00:00:00.000000Z'::TIMESTAMP) + ((8_000 - x) * 1_000L) AS ts
                    FROM long_sequence(8_000)
                )""", src8), ctx);

        final String ddl8 = """
                CREATE TABLE %s (
                    id LONG,
                    sym_bmp SYMBOL INDEX,
                    sym_post SYMBOL INDEX TYPE POSTING,
                    sym_delta SYMBOL INDEX TYPE POSTING DELTA INCLUDE (id, c_dbl, ts),
                    sym_ef SYMBOL INDEX TYPE POSTING EF INCLUDE (id, c_vc, ts),
                    c_vc VARCHAR,
                    c_dbl DOUBLE,
                    ts TIMESTAMP
                ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""";

        eng.execute(String.format(ddl8, ref8), ctx);
        eng.execute(String.format(ddl8, dst8), ctx);
        executeWithDirectSinkDisabled(eng, ctx, "INSERT INTO " + ref8 + " SELECT * FROM " + src8);
        drainWalQueue(eng);
        executeBatch(eng, ctx, "INSERT INTO " + dst8 + " SELECT * FROM " + src8);

        assertZeroWalTransactions(eng, ctx, dst8);
        assertAllPartitionsParquet(eng, ctx, dst8, 8);
        assertNoStagingDirsUnderDbRoot(eng.getConfiguration());
        TestUtils.assertEquals(
                dumpBatchQuery(eng, ctx, "SELECT * FROM " + ref8 + " ORDER BY ts, id"),
                dumpBatchQuery(eng, ctx, "SELECT * FROM " + dst8 + " ORDER BY ts, id")
        );
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, dst8,
                "SELECT id, c_dbl, ts FROM " + dst8 + " WHERE sym_delta = 'd_17' ORDER BY ts, id",
                "Index Scan", "covering index: sym_delta"
        );
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, dst8,
                "SELECT id, c_vc, ts FROM " + dst8 + " WHERE sym_ef = 'e_17' ORDER BY ts, id",
                "Index Scan", "covering index: sym_ef"
        );
    }

    private static void runMode2StreamingIndexedSuite(
            CairoEngine eng,
            SqlExecutionContext ctx,
            String tag
    ) throws SqlException {
        final String src = "m2_src_" + tag;
        final String ref = "m2_ref_" + tag;
        final String dst = "m2_dst_" + tag;

        // Strictly monotonic timestamps across 3 days with wide VARCHAR payloads so multiple
        // Mode-2 streaming flushes fire (both Rule 2 mid-partition and Rule 1 partition finalize)
        // without spilling!
        eng.execute(String.format("""
                CREATE TABLE %s AS (
                    SELECT
                        x AS id,
                        CASE WHEN x %% 37 = 0 THEN NULL ELSE ('b_' || (x %% 60)) END::SYMBOL AS sym_bmp,
                        ('p_' || (x %% 60))::SYMBOL AS sym_post,
                        ('d_' || (x %% 60))::SYMBOL AS sym_delta,
                        CASE WHEN x %% 41 = 0 THEN NULL ELSE ('e_' || (x %% 60)) END::SYMBOL AS sym_ef,
                        ('stream_vc_' || lpad(x::VARCHAR, 80, 'x'))::VARCHAR AS c_vc,
                        ('stream_st_' || x)::STRING AS c_str,
                        (x * 0.5)::DOUBLE AS c_dbl,
                        timestamp_sequence('2024-04-01T00:00:00.000000Z', 40_000_000L) AS ts
                    FROM long_sequence(6_000)
                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", src), ctx);

        final String ddl = """
                CREATE TABLE %s (
                    id LONG,
                    sym_bmp SYMBOL INDEX,
                    sym_post SYMBOL INDEX TYPE POSTING,
                    sym_delta SYMBOL INDEX TYPE POSTING DELTA INCLUDE (id, c_dbl, ts),
                    sym_ef SYMBOL INDEX TYPE POSTING EF INCLUDE (id, c_vc, c_str, ts),
                    c_vc VARCHAR,
                    c_str STRING,
                    c_dbl DOUBLE,
                    ts TIMESTAMP
                ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""";

        eng.execute(String.format(ddl, ref), ctx);
        eng.execute(String.format(ddl, dst), ctx);

        final long spillsBefore = ParquetPartitionSink.getSpilledSinkCountForTesting();
        executeWithDirectSinkDisabled(eng, ctx, "INSERT INTO " + ref + " SELECT * FROM " + src);
        drainWalQueue(eng);
        executeBatch(eng, ctx, "INSERT INTO " + dst + " SELECT * FROM " + src);

        Assert.assertEquals("ordered Mode-2 streaming must not spill", spillsBefore, ParquetPartitionSink.getSpilledSinkCountForTesting());
        assertZeroWalTransactions(eng, ctx, dst);
        assertAllPartitionsParquet(eng, ctx, dst, 3);
        assertNoStagingDirsUnderDbRoot(eng.getConfiguration());

        final String aggSql = "SELECT timestamp_floor('d', ts) AS d, count(), sum(id), round(sum(c_dbl), 2), count_distinct(sym_ef) FROM %s GROUP BY d ORDER BY d";
        TestUtils.assertEquals(
                dumpBatchQuery(eng, ctx, String.format(aggSql, ref)),
                dumpBatchQuery(eng, ctx, String.format(aggSql, dst))
        );
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, dst,
                "SELECT id, sym_bmp FROM " + dst + " WHERE sym_bmp = 'b_15' ORDER BY ts, id",
                "Index Scan", "keys: sym_bmp = 'b_15'"
        );
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, dst,
                "SELECT id, c_dbl, ts FROM " + dst + " WHERE sym_delta = 'd_22' ORDER BY ts, id",
                "Index Scan", "covering index: sym_delta"
        );
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, dst,
                "SELECT id, c_vc, c_str, ts FROM " + dst + " WHERE sym_ef = 'e_22' ORDER BY ts, id",
                "Index Scan", "covering index: sym_ef"
        );
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, dst,
                "SELECT id, c_vc, ts FROM " + dst + " WHERE sym_ef IS NULL ORDER BY ts, id",
                "Index Scan", "covering index: sym_ef"
        );
    }

    private static void runMode3SpilledIndexedSuite(
            CairoEngine eng,
            SqlExecutionContext ctx,
            String tag,
            boolean isTestFallbackDrain
    ) throws SqlException {
        // A. Multi-partition unsorted spill (4 days -> exercises P >= W when W = 4!).
        final String src = "m3_src_" + tag;
        final String ref = "m3_ref_" + tag;
        final String dst = "m3_dst_" + tag;
        eng.execute(String.format("""
                CREATE TABLE %s AS (
                    SELECT
                        x AS id,
                        CASE WHEN x %% 43 = 0 THEN NULL ELSE ('b_' || (x %% 60)) END::SYMBOL AS sym_bmp,
                        ('p_' || (x %% 60))::SYMBOL AS sym_post,
                        ('d_' || (x %% 60))::SYMBOL AS sym_delta,
                        CASE WHEN x %% 47 = 0 THEN NULL ELSE ('e_' || (x %% 60)) END::SYMBOL AS sym_ef,
                        ('spill_vc_' || lpad(x::VARCHAR, 72, 'v'))::VARCHAR AS c_vc,
                        ('spill_st_' || x)::STRING AS c_str,
                        (x * 0.25)::DOUBLE AS c_dbl,
                        dateadd('d', -(x %% 4)::INT, '2024-06-10T00:00:00.000000Z'::TIMESTAMP) + ((12_000 - x) * 1_000L) AS ts
                    FROM long_sequence(8_000)
                )""", src), ctx);

        final String ddl = """
                CREATE TABLE %s (
                    id LONG,
                    sym_bmp SYMBOL INDEX,
                    sym_post SYMBOL INDEX TYPE POSTING,
                    sym_delta SYMBOL INDEX TYPE POSTING DELTA INCLUDE (id, c_dbl, ts),
                    sym_ef SYMBOL INDEX TYPE POSTING EF INCLUDE (id, c_vc, c_str, ts),
                    c_vc VARCHAR,
                    c_str STRING,
                    c_dbl DOUBLE,
                    ts TIMESTAMP
                ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""";

        eng.execute(String.format(ddl, ref), ctx);
        eng.execute(String.format(ddl, dst), ctx);
        executeWithDirectSinkDisabled(eng, ctx, "INSERT INTO " + ref + " SELECT * FROM " + src);
        drainWalQueue(eng);

        final long spillsBefore = ParquetPartitionSink.getSpilledSinkCountForTesting();
        executeBatch(eng, ctx, "INSERT INTO " + dst + " SELECT * FROM " + src);
        Assert.assertTrue(
                "expected Mode-3 spill to fire on indexed unsorted insert",
                ParquetPartitionSink.getSpilledSinkCountForTesting() > spillsBefore
        );
        assertZeroWalTransactions(eng, ctx, dst);
        assertAllPartitionsParquet(eng, ctx, dst, 4);
        assertNoStagingDirsUnderDbRoot(eng.getConfiguration());

        final String aggSql = "SELECT timestamp_floor('d', ts) AS d, count(), sum(id), round(sum(c_dbl), 2), count_distinct(sym_ef) FROM %s GROUP BY d ORDER BY d";
        TestUtils.assertEquals(
                dumpBatchQuery(eng, ctx, String.format(aggSql, ref)),
                dumpBatchQuery(eng, ctx, String.format(aggSql, dst))
        );
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, dst,
                "SELECT id, sym_bmp FROM " + dst + " WHERE sym_bmp = 'b_9' ORDER BY ts, id",
                "Index Scan", "keys: sym_bmp = 'b_9'"
        );
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, dst,
                "SELECT id, c_dbl, ts FROM " + dst + " WHERE sym_delta = 'd_11' ORDER BY ts, id",
                "Index Scan", "covering index: sym_delta"
        );
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, dst,
                "SELECT id, c_vc, c_str, ts FROM " + dst + " WHERE sym_ef = 'e_11' ORDER BY ts, id",
                "Index Scan", "covering index: sym_ef"
        );
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, dst,
                "SELECT id, c_vc, ts FROM " + dst + " WHERE sym_ef IS NULL ORDER BY ts, id",
                "Index Scan", "covering index: sym_ef"
        );

        // B. Single-partition unsorted spill (1 day -> exercises 1 <= P < W parallel spilled merger!).
        final String src1p = "m3_1p_src_" + tag;
        final String dst1p = "m3_1p_dst_" + tag;
        eng.execute(String.format("""
                CREATE TABLE %s AS (
                    SELECT
                        x AS id,
                        ('b_' || (x %% 50))::SYMBOL AS sym_bmp,
                        ('p_' || (x %% 50))::SYMBOL AS sym_post,
                        ('d_' || (x %% 50))::SYMBOL AS sym_delta,
                        ('e_' || (x %% 50))::SYMBOL AS sym_ef,
                        ('onepart_vc_' || lpad(x::VARCHAR, 72, 'q'))::VARCHAR AS c_vc,
                        ('onepart_st_' || x)::STRING AS c_str,
                        (x * 0.5)::DOUBLE AS c_dbl,
                        '2024-06-15T00:00:00.000000Z'::TIMESTAMP + ((6_000 - x) * 1_000L) AS ts
                    FROM long_sequence(5_000)
                )""", src1p), ctx);
        eng.execute(String.format(ddl, dst1p), ctx);
        final long spillsBefore1p = ParquetPartitionSink.getSpilledSinkCountForTesting();
        executeBatch(eng, ctx, "INSERT INTO " + dst1p + " SELECT * FROM " + src1p);
        Assert.assertTrue(
                "expected 1-partition unsorted insert to trigger Mode-3 spill",
                ParquetPartitionSink.getSpilledSinkCountForTesting() > spillsBefore1p
        );
        assertZeroWalTransactions(eng, ctx, dst1p);
        assertAllPartitionsParquet(eng, ctx, dst1p, 1);
        assertNoStagingDirsUnderDbRoot(eng.getConfiguration());
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, dst1p,
                "SELECT id, c_vc, c_str, ts FROM " + dst1p + " WHERE sym_ef = 'e_13' ORDER BY ts, id",
                "Index Scan", "covering index: sym_ef"
        );

        if (!isTestFallbackDrain) {
            return;
        }

        // C. Mode-3 mid-stream APPEND_OVERLAP fallback drain on an indexed covering table!
        final String ovSrc = "m3_ov_src_" + tag;
        final String fbOv = "m3_fb_ov_" + tag;
        eng.execute(String.format(
                "CREATE TABLE %s AS ("
                        + "SELECT * FROM %s "
                        + "UNION ALL "
                        + "SELECT (90_000L + x) AS id, 'late_b'::SYMBOL AS sym_bmp, 'late_p'::SYMBOL AS sym_post, "
                        + "'late_d'::SYMBOL AS sym_delta, 'late_e'::SYMBOL AS sym_ef, 'late_vc'::VARCHAR AS c_vc, "
                        + "'late_st'::STRING AS c_str, 42.0::DOUBLE AS c_dbl, "
                        + "timestamp_sequence('2024-06-20T00:00:00.000000Z', 1_000L) AS ts "
                        + "FROM long_sequence(200))",
                ovSrc, src
        ), ctx);
        eng.execute(String.format(ddl, fbOv), ctx);
        eng.execute(
                "INSERT INTO " + fbOv + " VALUES (999_999L, 'pre_b', 'pre_p', 'pre_d', 'pre_e', 'pre_vc', 'pre_st', 1.0, '2024-06-20T00:00:00.000000Z')",
                ctx
        );
        drainWalQueue(eng);
        final long spillsBeforeOv = ParquetPartitionSink.getSpilledSinkCountForTesting();
        executeBatch(eng, ctx, "INSERT INTO " + fbOv + " SELECT * FROM " + ovSrc);
        drainWalQueue(eng);
        Assert.assertTrue(
                "expected mid-stream overlap fallback to spill before hitting late overlap partition",
                ParquetPartitionSink.getSpilledSinkCountForTesting() > spillsBeforeOv
        );
        assertNoStagingDirsUnderDbRoot(eng.getConfiguration());
        TestUtils.assertEquals(
                "count\tmin\tmax\n8201\t1\t999999\n",
                dumpBatchQuery(eng, ctx, "SELECT count(), min(id), max(id) FROM " + fbOv)
        );
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, fbOv,
                "SELECT id, c_vc, c_str, ts FROM " + fbOv + " WHERE sym_ef = 'e_11' ORDER BY ts, id",
                "Index Scan", "covering index: sym_ef"
        );
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, fbOv,
                "SELECT id, c_vc, c_str, ts FROM " + fbOv + " WHERE sym_ef = 'late_e' ORDER BY ts, id",
                "Index Scan", "covering index: sym_ef"
        );

        // D. Mode-3 post-stage publish decline fallback drain on an indexed covering table!
        final String fbPub = "m3_fb_pub_" + tag;
        eng.execute(String.format(ddl, fbPub), ctx);
        final AtomicBoolean injected = new AtomicBoolean(false);
        ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(() -> {
            if (injected.compareAndSet(false, true)) {
                final TableToken tok = eng.verifyTableName(fbPub);
                try (TableWriterAPI ww = eng.getWalWriter(tok)) {
                    final TableWriter.Row row = ww.newRow(1_718_841_600_000_000L); // 2024-06-20
                    row.putLong(0, 777_777L);
                    row.putSym(1, "conc_b");
                    row.putSym(2, "conc_p");
                    row.putSym(3, "conc_d");
                    row.putSym(4, "conc_e");
                    row.putVarchar(5, new Utf8String("conc_vc"));
                    row.putStr(6, "conc_st");
                    row.putDouble(7, 88.5);
                    row.append();
                    ww.commit();
                }
            }
        });
        try {
            executeBatch(eng, ctx, "INSERT INTO " + fbPub + " SELECT * FROM " + src);
        } finally {
            ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(null);
        }
        drainWalQueue(eng);
        Assert.assertTrue("afterStageBeforePublishHook must have fired after Mode-3 staging", injected.get());
        assertNoStagingDirsUnderDbRoot(eng.getConfiguration());
        TestUtils.assertEquals(
                "count\tmin\tmax\n8001\t1\t777777\n",
                dumpBatchQuery(eng, ctx, "SELECT count(), min(id), max(id) FROM " + fbPub)
        );
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, fbPub,
                "SELECT id, c_vc, c_str, ts FROM " + fbPub + " WHERE sym_ef = 'e_11' ORDER BY ts, id",
                "Index Scan", "covering index: sym_ef"
        );
        assertIndexedQueriesMatchNoIndex(
                eng, ctx, fbPub,
                "SELECT id, c_vc, c_str, ts FROM " + fbPub + " WHERE sym_ef = 'conc_e' ORDER BY ts, id",
                "Index Scan", "covering index: sym_ef"
        );
    }

    private void assertAllPartitionsParquet(String tableName, int expectedPartitionCount) throws SqlException {
        assertAllPartitionsParquet(engine, sqlExecutionContext, tableName, expectedPartitionCount);
    }

    private void assertNoStagingDirsUnderDbRoot() {
        assertNoStagingDirsUnderDbRoot(configuration);
    }

    private void assertTableParity(String expectedTable, String actualTable) throws SqlException {
        final String expected = dumpBatchQuery("SELECT * FROM " + expectedTable + " ORDER BY ts, id");
        final String actual = dumpBatchQuery("SELECT * FROM " + actualTable + " ORDER BY ts, id");
        TestUtils.assertEquals("BATCH parity mismatch for " + actualTable, expected, actual);
    }

    private void assertZeroWalTransactions(String tableName) throws SqlException {
        assertZeroWalTransactions(engine, sqlExecutionContext, tableName);
    }

    private String dumpBatchQuery(String sql) throws SqlException {
        return dumpBatchQuery(engine, sqlExecutionContext, sql);
    }

    private void executeWithDirectSinkDisabled(String sql) throws SqlException {
        executeWithDirectSinkDisabled(engine, sqlExecutionContext, sql);
    }

    private void executeWithEngine(QueryEngine engineMode, String sql) throws SqlException {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(engineMode);
        try {
            execute(sql);
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }
}
