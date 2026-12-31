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
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CompositeAwarePartitionFrameCursor;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.FullBwdPartitionFrameCursor;
import io.questdb.cairo.FullFwdPartitionFrameCursor;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.MmapPrefetchCoordinator;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.table.ParquetFilterState;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Deterministic tests for multi-partition {@code FORMAT PARQUET (mmap)} cross-partition prefetch,
 * coordinator handoff (zero duplicate {@code MADV_WILLNEED}), stateless pushdown &amp; interval
 * row-group discovery, non-blocking footer prefetch, adaptive Phase-2 late-materialization
 * cross-partition prefetch, guardrails, concurrency, and fault injection.
 */
public class BatchParquetCrossPartitionMmapPrefetchTest extends AbstractBatchEngineTest {

    @Test
    public void testColdMultiPartitionUnfilteredAndBackwardCrossPartitionHandoff() throws Exception {
        final PartitionOpenTrackingFilesFacade trackingFf = new PartitionOpenTrackingFilesFacade();
        final String prevMode = configuration.getBatchReadMode().getName();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        try {
            runWithTrackingFf(trackingFf, (engine, compiler, context) -> {
                createDailyParquetTable(engine, context, "cross_unfilt_pq", 6, 10_000);

                // 1. Forward full scan across 6 cold Parquet partitions (60 RGs total):
                //    partition 0 prefetches at initial claim; partitions 1..5 prefetch cross-partition
                //    with full lookahead (not capped at 4 RGs) and hand off cleanly with 0 duplicate madvise.
                resetCold(engine, trackingFf);
                final String expectedFwd = executeWithEngine(compiler, context, QueryEngine.LEGACY, "SELECT count(), sum(a) FROM cross_unfilt_pq");
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, "SELECT count(), sum(a) FROM cross_unfilt_pq", expectedFwd);
                Assert.assertEquals(6, trackingFf.openedParquetDirs.size());
                Assert.assertEquals(1L, TableScan.getGlobalInitialPartitionPrefetchCalls());
                Assert.assertEquals(5L, TableScan.getGlobalCrossPartitionPrefetchCalls());
                Assert.assertEquals(5L, TableScan.getGlobalCrossPartitionAdoptedCoordinators());
                Assert.assertEquals(
                        60L,
                        TableScan.getGlobalInitialPartitionPrefetchedRgs() + TableScan.getGlobalCrossPartitionPrefetchedRgs()
                );
                Assert.assertEquals(
                        "expected exactly 6 coalesced MADV_WILLNEED calls across 6 partitions (0 duplicates)",
                        6L,
                        MmapPrefetchCoordinator.getGlobalPrefetchCalls()
                );
                Assert.assertEquals(60L, MmapPrefetchCoordinator.getGlobalPrefetchedRgs());

                // Verify exact parity with batch explicit-IO engine and full assertQuery().returns() two-pass check.
                assertBatchIoParity(compiler, context, "SELECT count(), sum(a) FROM cross_unfilt_pq", expectedFwd);
                assertBatchQueryReturns(engine, context, "SELECT count(), sum(a) FROM cross_unfilt_pq", expectedFwd);

                // 2. Backward full scan (ORDER BY ts DESC) across 6 cold Parquet partitions:
                final String bwdSql = "SELECT a FROM cross_unfilt_pq ORDER BY ts DESC";
                final String expectedBwd = executeWithEngine(compiler, context, QueryEngine.LEGACY, bwdSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, bwdSql, expectedBwd);
                Assert.assertEquals(6, trackingFf.openedParquetDirs.size());
                Assert.assertEquals(1L, TableScan.getGlobalInitialPartitionPrefetchCalls());
                Assert.assertEquals(5L, TableScan.getGlobalCrossPartitionPrefetchCalls());
                Assert.assertEquals(5L, TableScan.getGlobalCrossPartitionAdoptedCoordinators());
                Assert.assertEquals(
                        60L,
                        TableScan.getGlobalInitialPartitionPrefetchedRgs() + TableScan.getGlobalCrossPartitionPrefetchedRgs()
                );
                Assert.assertEquals(6L, MmapPrefetchCoordinator.getGlobalPrefetchCalls());
                Assert.assertEquals(60L, MmapPrefetchCoordinator.getGlobalPrefetchedRgs());
                assertBatchIoParity(compiler, context, bwdSql, expectedBwd);
            });
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        }
    }

    @Test
    public void testFilteredScanWithRowGroupPruningFooterPrefetchAndSchemaEvolution() throws Exception {
        final PartitionOpenTrackingFilesFacade trackingFf = new PartitionOpenTrackingFilesFacade();
        final String prevMode = configuration.getBatchReadMode().getName();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        try {
            runWithTrackingFf(trackingFf, (engine, compiler, context) -> {
                // 6 daily Parquet partitions (10 RGs of 1,000 rows each).
                // RG r within each day has rg_bucket = r (for days 1, 2, 4, 5, 6), while day 3 has rg_bucket = 99
                // so all 10 RGs of day 3 are pruned when filtering on rg_bucket IN (0, 5).
                engine.execute(
                        """
                                CREATE TABLE filt_pq (
                                    ts TIMESTAMP,
                                    a LONG,
                                    rg_bucket INT,
                                    payload VARCHAR
                                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""",
                        context
                );
                for (int day = 1; day <= 6; day++) {
                    final long base = (day - 1L) * 10_000L;
                    final String bucketExpr = day == 3 ? "99" : "((x - 1) / 1000)::INT";
                    if (day <= 2) {
                        engine.execute(
                                "INSERT INTO filt_pq (ts, a, rg_bucket, payload) "
                                        + "SELECT ('2024-01-0" + day + "'::TIMESTAMP + (x - 1) * 8_000_000L)::TIMESTAMP, "
                                        + base + " + x, "
                                        + bucketExpr + ", "
                                        + "rpad('p" + day + "_' || x::VARCHAR, 96, 'z') "
                                        + "FROM long_sequence(10_000)",
                                context
                        );
                    } else {
                        final String payloadCol = day <= 4 ? "payload" : "payload_v2";
                        engine.execute(
                                "INSERT INTO filt_pq (ts, a, rg_bucket, " + payloadCol + ", extra) "
                                        + "SELECT ('2024-01-0" + day + "'::TIMESTAMP + (x - 1) * 8_000_000L)::TIMESTAMP, "
                                        + base + " + x, "
                                        + bucketExpr + ", "
                                        + "rpad('p" + day + "_' || x::VARCHAR, 96, 'z'), "
                                        + "x "
                                        + "FROM long_sequence(10_000)",
                                context
                        );
                    }
                    if (day == 2) {
                        // Schema evolution between partitions: add column & convert closed days.
                        engine.execute("ALTER TABLE filt_pq ADD COLUMN extra LONG", context);
                    }
                    if (day == 4) {
                        engine.execute("ALTER TABLE filt_pq RENAME COLUMN payload TO payload_v2", context);
                    }
                }
                // Insert a temporary day-7 partition so day 6 can also be converted to Parquet, then drop day 7.
                engine.execute(
                        "INSERT INTO filt_pq (ts, a, rg_bucket, payload_v2, extra) VALUES ('2024-01-07T00:00:00', 0, 0, 'tail', 0)",
                        context
                );
                engine.execute("ALTER TABLE filt_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-07'", context);
                engine.execute("ALTER TABLE filt_pq DROP PARTITION LIST '2024-01-07'", context);

                // 1. Selective pushdown filter with gapped surviving RGs (0 and 5 per matching partition)
                //    AND an all-pruned partition in the middle (day 3 has rg_bucket = 99).
                final String gappedSql = "SELECT count(), sum(a), sum(extra), count(payload_v2) "
                        + "FROM filt_pq WHERE rg_bucket = 0 OR rg_bucket = 5";
                final String expectedGapped = executeWithEngine(compiler, context, QueryEngine.LEGACY, gappedSql);

                resetCold(engine, trackingFf);
                ParquetRowGroupFilter.resetRowGroupsSkipped();
                ParquetPartitionDecoder.resetGlobalPageIndexPrefetchCounters();
                assertBatchMmapEquals(compiler, context, gappedSql, expectedGapped);
                final int skippedCold = ParquetRowGroupFilter.getRowGroupsSkipped();
                // 5 matching days skip 8 RGs each (40) + day 3 skips all 10 RGs = 50 exact skipped RGs (zero double-counting).
                Assert.assertEquals(
                        "cross-partition filter evaluation must not double-count skipped row groups",
                        50,
                        skippedCold
                );
                Assert.assertTrue(
                        "filtered scan must trigger cross-partition prefetch on surviving partitions",
                        TableScan.getGlobalCrossPartitionPrefetchCalls() >= 3
                );
                Assert.assertTrue(
                        "filtered scan must adopt pending coordinators on partition transition",
                        TableScan.getGlobalCrossPartitionAdoptedCoordinators() >= 3
                );
                Assert.assertTrue(
                        "filtered scan must prefetch Thrift footers non-blockingly",
                        ParquetPartitionDecoder.getGlobalPageIndexFooterPrefetchCalls() >= 3
                );
                // Only surviving RGs (2 per day x 5 matching days = 10 RGs total) should be prefetched for Phase-1!
                Assert.assertEquals(
                        "pruned RGs must never be prefetched across partitions",
                        10L,
                        TableScan.getGlobalInitialPartitionPrefetchedRgs() + TableScan.getGlobalCrossPartitionPrefetchedRgs()
                );
                assertBatchIoParity(compiler, context, gappedSql, expectedGapped);
                assertBatchQueryReturns(engine, context, gappedSql, expectedGapped);

                // 2. All-pruned next partition: only day 1 matches (a <= 10_000 AND rg_bucket = 0).
                //    Day 2 has 0 surviving RGs -> must issue 0 cross-partition data prefetches and NOT cascade-open day 3..6!
                //    (Note: day 2 IS opened as the immediate next candidate, evaluated as 0 surviving RGs, and no data madvise is issued.)
                final String singleMatchSql = "SELECT count(), sum(a) FROM filt_pq WHERE rg_bucket = 99";
                final String expectedDay3 = executeWithEngine(compiler, context, QueryEngine.LEGACY, singleMatchSql);
                resetCold(engine, trackingFf);
                ParquetRowGroupFilter.resetRowGroupsSkipped();
                assertBatchMmapEquals(compiler, context, singleMatchSql, expectedDay3);
                Assert.assertEquals(50, ParquetRowGroupFilter.getRowGroupsSkipped());
                Assert.assertEquals(
                        "all-pruned partitions after day 3 must receive 0 cross-partition data prefetches",
                        0L,
                        TableScan.getGlobalCrossPartitionPrefetchCalls()
                );
                Assert.assertEquals(10L, TableScan.getGlobalInitialPartitionPrefetchedRgs());
                assertBatchIoParity(compiler, context, singleMatchSql, expectedDay3);

                // 3. Backward filtered scan with gapped surviving RGs and schema evolution:
                final String bwdFilteredSql = "SELECT a, payload_v2 FROM filt_pq WHERE rg_bucket = 0 OR rg_bucket = 5 ORDER BY ts DESC";
                final String expectedBwdFiltered = executeWithEngine(compiler, context, QueryEngine.LEGACY, bwdFilteredSql);
                resetCold(engine, trackingFf);
                ParquetRowGroupFilter.resetRowGroupsSkipped();
                assertBatchMmapEquals(compiler, context, bwdFilteredSql, expectedBwdFiltered);
                Assert.assertEquals(50, ParquetRowGroupFilter.getRowGroupsSkipped());
                Assert.assertTrue(TableScan.getGlobalCrossPartitionPrefetchCalls() >= 3);
                Assert.assertTrue(TableScan.getGlobalCrossPartitionAdoptedCoordinators() >= 3);
                Assert.assertEquals(
                        10L,
                        TableScan.getGlobalInitialPartitionPrefetchedRgs() + TableScan.getGlobalCrossPartitionPrefetchedRgs()
                );
                assertBatchIoParity(compiler, context, bwdFilteredSql, expectedBwdFiltered);
            });
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        }
    }

    @Test
    public void testIntervalFilterForwardBackwardDisjointAndDynamicRfNeverOpensPrunedPartitions() throws Exception {
        final PartitionOpenTrackingFilesFacade trackingFf = new PartitionOpenTrackingFilesFacade();
        final String prevMode = configuration.getBatchReadMode().getName();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        try {
            runWithTrackingFf(trackingFf, (engine, compiler, context) -> {
                createDailyParquetTable(engine, context, "iv_pq", 6, 10_000);

                // 1. Contiguous interval forward: days 2..4 only (days 1, 5, 6 MUST NEVER be opened).
                final String ivFwdSql = "SELECT count(), sum(a) FROM iv_pq WHERE ts >= '2024-01-02' AND ts < '2024-01-05'";
                final String expectedIvFwd = executeWithEngine(compiler, context, QueryEngine.LEGACY, ivFwdSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, ivFwdSql, expectedIvFwd);
                Assert.assertEquals(3, trackingFf.openedParquetDirs.size());
                Assert.assertFalse(trackingFf.hasOpenedDirContaining("2024-01-01"));
                Assert.assertTrue(trackingFf.hasOpenedDirContaining("2024-01-02"));
                Assert.assertTrue(trackingFf.hasOpenedDirContaining("2024-01-03"));
                Assert.assertTrue(trackingFf.hasOpenedDirContaining("2024-01-04"));
                Assert.assertFalse(trackingFf.hasOpenedDirContaining("2024-01-05"));
                Assert.assertFalse(trackingFf.hasOpenedDirContaining("2024-01-06"));
                Assert.assertEquals(1L, TableScan.getGlobalInitialPartitionPrefetchCalls());
                Assert.assertEquals(2L, TableScan.getGlobalCrossPartitionPrefetchCalls());
                Assert.assertEquals(2L, TableScan.getGlobalCrossPartitionAdoptedCoordinators());
                Assert.assertEquals(3L, MmapPrefetchCoordinator.getGlobalPrefetchCalls());
                assertBatchIoParity(compiler, context, ivFwdSql, expectedIvFwd);
                assertBatchQueryReturns(engine, context, ivFwdSql, expectedIvFwd);

                // 2. Contiguous interval backward: days 2..4 only (ORDER BY ts DESC).
                final String ivBwdSql = "SELECT a FROM iv_pq WHERE ts >= '2024-01-02' AND ts < '2024-01-05' ORDER BY ts DESC";
                final String expectedIvBwd = executeWithEngine(compiler, context, QueryEngine.LEGACY, ivBwdSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, ivBwdSql, expectedIvBwd);
                Assert.assertEquals(3, trackingFf.openedParquetDirs.size());
                Assert.assertFalse(trackingFf.hasOpenedDirContaining("2024-01-01"));
                Assert.assertFalse(trackingFf.hasOpenedDirContaining("2024-01-05"));
                Assert.assertFalse(trackingFf.hasOpenedDirContaining("2024-01-06"));
                Assert.assertEquals(1L, TableScan.getGlobalInitialPartitionPrefetchCalls());
                Assert.assertEquals(2L, TableScan.getGlobalCrossPartitionPrefetchCalls());
                Assert.assertEquals(2L, TableScan.getGlobalCrossPartitionAdoptedCoordinators());
                Assert.assertEquals(3L, MmapPrefetchCoordinator.getGlobalPrefetchCalls());
                assertBatchIoParity(compiler, context, ivBwdSql, expectedIvBwd);

                // 3. Partial-partition backward interval (ends mid-day on 2024-01-04 and starts mid-day on 2024-01-02).
                final String partialBwdSql = "SELECT a FROM iv_pq WHERE ts >= '2024-01-02T12:00:00' AND ts < '2024-01-04T06:00:00' ORDER BY ts DESC";
                final String expectedPartialBwd = executeWithEngine(compiler, context, QueryEngine.LEGACY, partialBwdSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, partialBwdSql, expectedPartialBwd);
                Assert.assertEquals(3, trackingFf.openedParquetDirs.size());
                Assert.assertFalse(trackingFf.hasOpenedDirContaining("2024-01-01"));
                Assert.assertFalse(trackingFf.hasOpenedDirContaining("2024-01-05"));
                Assert.assertFalse(trackingFf.hasOpenedDirContaining("2024-01-06"));
                Assert.assertEquals(2L, TableScan.getGlobalCrossPartitionPrefetchCalls());
                Assert.assertEquals(2L, TableScan.getGlobalCrossPartitionAdoptedCoordinators());
                assertBatchIoParity(compiler, context, partialBwdSql, expectedPartialBwd);

                // 4. Disjoint multi-interval (days 2 and 5 only): skips 1, 3, 4, 6 cleanly both forward and backward.
                final String disjointFwdSql = "SELECT count(), sum(a) FROM iv_pq WHERE ts IN '2024-01-02' OR ts IN '2024-01-05'";
                final String expectedDisjointFwd = executeWithEngine(compiler, context, QueryEngine.LEGACY, disjointFwdSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, disjointFwdSql, expectedDisjointFwd);
                Assert.assertEquals(2, trackingFf.openedParquetDirs.size());
                Assert.assertTrue(trackingFf.hasOpenedDirContaining("2024-01-02"));
                Assert.assertTrue(trackingFf.hasOpenedDirContaining("2024-01-05"));
                Assert.assertFalse(trackingFf.hasOpenedDirContaining("2024-01-01"));
                Assert.assertFalse(trackingFf.hasOpenedDirContaining("2024-01-03"));
                Assert.assertFalse(trackingFf.hasOpenedDirContaining("2024-01-04"));
                Assert.assertFalse(trackingFf.hasOpenedDirContaining("2024-01-06"));
                Assert.assertEquals(1L, TableScan.getGlobalInitialPartitionPrefetchCalls());
                Assert.assertEquals(1L, TableScan.getGlobalCrossPartitionPrefetchCalls());
                Assert.assertEquals(1L, TableScan.getGlobalCrossPartitionAdoptedCoordinators());
                Assert.assertEquals(2L, MmapPrefetchCoordinator.getGlobalPrefetchCalls());

                final String disjointBwdSql = "SELECT a FROM iv_pq WHERE ts IN '2024-01-02' OR ts IN '2024-01-05' ORDER BY ts DESC";
                final String expectedDisjointBwd = executeWithEngine(compiler, context, QueryEngine.LEGACY, disjointBwdSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, disjointBwdSql, expectedDisjointBwd);
                Assert.assertEquals(2, trackingFf.openedParquetDirs.size());
                Assert.assertTrue(trackingFf.hasOpenedDirContaining("2024-01-02"));
                Assert.assertTrue(trackingFf.hasOpenedDirContaining("2024-01-05"));
                Assert.assertEquals(1L, TableScan.getGlobalCrossPartitionPrefetchCalls());
                Assert.assertEquals(1L, TableScan.getGlobalCrossPartitionAdoptedCoordinators());

                // 5. Dynamic Level-1 Runtime Filter interval pruning via hash join against small dim table:
                //    Level-1 RF builds a dynamic [minTs, maxTs] interval [2024-01-02, 2024-01-03], pruning days 1, 4, 5, 6.
                engine.execute("CREATE TABLE dim_ts (ts TIMESTAMP, k LONG)", context);
                engine.execute(
                        "INSERT INTO dim_ts VALUES ('2024-01-02T00:00:00', 1), ('2024-01-03T00:00:00', 2)",
                        context
                );
                final String rfJoinSqlBase = "SELECT count(), sum(p.a) FROM iv_pq p JOIN dim_ts d ON p.ts = d.ts";
                final String rfJoinSql = "SELECT /*+ leading(p d) runtime_filter */ count(), sum(p.a) FROM iv_pq p JOIN dim_ts d ON p.ts = d.ts";
                final String expectedRfJoin = executeWithEngine(compiler, context, QueryEngine.LEGACY, rfJoinSqlBase);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, rfJoinSql, expectedRfJoin);
                Assert.assertEquals(2, trackingFf.openedParquetDirs.size());
                Assert.assertTrue(trackingFf.hasOpenedDirContaining("2024-01-02"));
                Assert.assertTrue(trackingFf.hasOpenedDirContaining("2024-01-03"));
                Assert.assertFalse("RF-pruned day 1 must never open", trackingFf.hasOpenedDirContaining("2024-01-01"));
                Assert.assertFalse("RF-pruned day 4 must never open", trackingFf.hasOpenedDirContaining("2024-01-04"));
                Assert.assertFalse("RF-pruned day 5 must never open", trackingFf.hasOpenedDirContaining("2024-01-05"));
                Assert.assertFalse("RF-pruned day 6 must never open", trackingFf.hasOpenedDirContaining("2024-01-06"));
                assertBatchIoParity(compiler, context, rfJoinSql, expectedRfJoin);

                // 6. Multiple disjoint intervals inside the SAME partition (day 1) + day 3 (both forward and backward):
                //    Exercises searchPartitionIndex == currentPartition guard in IntervalFwd/BwdPartitionFrameCursor.
                final String multiInPartFwdSql = "SELECT count(), sum(a) FROM iv_pq "
                        + "WHERE (ts >= '2024-01-01T00:05:00' AND ts < '2024-01-01T00:10:00') "
                        + "OR (ts >= '2024-01-01T00:20:00' AND ts < '2024-01-01T00:25:00') "
                        + "OR (ts >= '2024-01-03T00:00:00' AND ts < '2024-01-04T00:00:00')";
                final String expectedMultiInPartFwd = executeWithEngine(compiler, context, QueryEngine.LEGACY, multiInPartFwdSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, multiInPartFwdSql, expectedMultiInPartFwd);
                Assert.assertEquals(2, trackingFf.openedParquetDirs.size());
                Assert.assertTrue(trackingFf.hasOpenedDirContaining("2024-01-01"));
                Assert.assertTrue(trackingFf.hasOpenedDirContaining("2024-01-03"));
                Assert.assertFalse(trackingFf.hasOpenedDirContaining("2024-01-02"));
                Assert.assertFalse(trackingFf.hasOpenedDirContaining("2024-01-04"));
                assertBatchIoParity(compiler, context, multiInPartFwdSql, expectedMultiInPartFwd);

                final String multiInPartBwdSql = "SELECT a FROM iv_pq "
                        + "WHERE (ts >= '2024-01-01T00:05:00' AND ts < '2024-01-01T00:10:00') "
                        + "OR (ts >= '2024-01-01T00:20:00' AND ts < '2024-01-01T00:25:00') "
                        + "OR (ts >= '2024-01-03T00:00:00' AND ts < '2024-01-04T00:00:00') ORDER BY ts DESC";
                final String expectedMultiInPartBwd = executeWithEngine(compiler, context, QueryEngine.LEGACY, multiInPartBwdSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, multiInPartBwdSql, expectedMultiInPartBwd);
                Assert.assertEquals(2, trackingFf.openedParquetDirs.size());
                Assert.assertTrue(trackingFf.hasOpenedDirContaining("2024-01-01"));
                Assert.assertTrue(trackingFf.hasOpenedDirContaining("2024-01-03"));
                Assert.assertFalse(trackingFf.hasOpenedDirContaining("2024-01-02"));
                assertBatchIoParity(compiler, context, multiInPartBwdSql, expectedMultiInPartBwd);
            });
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        }
    }

    @Test
    public void testPhase2AdaptiveCrossPartitionPrefetchDenseVsUltraSelective() throws Exception {
        final PartitionOpenTrackingFilesFacade trackingFf = new PartitionOpenTrackingFilesFacade();
        final String prevMode = configuration.getBatchReadMode().getName();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        try {
            // Single-worker pool makes claim-vs-decode ordering strictly deterministic across partitions so
            // cross-partition Phase-2 promotion and decay counts never depend on CI thread scheduling.
            runWithTrackingFf(trackingFf, 1, (engine, compiler, context) -> {
                createDailyParquetTable(engine, context, "phase2_pq", 6, 10_000);

                // 1. Dense Phase-2 late-materialization query:
                //    Dictionary/late filter on sym_tag keeps ~87.5% of rows in every RG while late-materializing
                //    wide `url` column. Once Phase-2 proves dense, all 5 subsequent partitions prefetch `url`.
                final String denseSql = "SELECT count(), sum(length(url)) FROM phase2_pq WHERE sym_tag <> 'tag_0'";
                final String expectedDense = executeWithEngine(compiler, context, QueryEngine.LEGACY, denseSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, denseSql, expectedDense);
                Assert.assertEquals(6, trackingFf.openedParquetDirs.size());
                Assert.assertEquals(5L, TableScan.getGlobalCrossPartitionPrefetchCalls());
                Assert.assertEquals(5L, TableScan.getGlobalCrossPartitionAdoptedCoordinators());
                Assert.assertEquals(
                        "dense Phase-2 dict query must trigger cross-partition Phase-2 prefetch on all 5 transitions",
                        5L,
                        TableScan.getGlobalCrossPartitionPhase2PrefetchCalls()
                );
                Assert.assertEquals(40L, TableScan.getGlobalCrossPartitionPhase2PrefetchedRgs());
                assertBatchIoParity(compiler, context, denseSql, expectedDense);
                assertBatchQueryReturns(engine, context, denseSql, expectedDense);

                // 2. Dense non-dict late filter (50% selectivity -> full-window payload decode fallback):
                //    Promotes Phase-2 via per-slot RG hit-density gate and prefetches across all 5 transitions.
                final String denseLateSql = "SELECT count(), sum(length(url)) FROM phase2_pq WHERE a % 2 = 0";
                final String expectedDenseLate = executeWithEngine(compiler, context, QueryEngine.LEGACY, denseLateSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, denseLateSql, expectedDenseLate);
                Assert.assertEquals(6, trackingFf.openedParquetDirs.size());
                Assert.assertEquals(5L, TableScan.getGlobalCrossPartitionPrefetchCalls());
                Assert.assertEquals(5L, TableScan.getGlobalCrossPartitionAdoptedCoordinators());
                Assert.assertEquals(
                        "dense 50% late-filter query must promote Phase-2 across all 5 transitions",
                        5L,
                        TableScan.getGlobalCrossPartitionPhase2PrefetchCalls()
                );
                assertBatchIoParity(compiler, context, denseLateSql, expectedDenseLate);

                // 3. Moderate-selectivity Phase-2 query (20% rows match in every RG -> sparse decodePacked/decodeRemainingColumns
                //    ramps adaptive Phase-2 lookahead and triggers cross-partition Phase-2 prefetch for wide `url`).
                final String moderateSql = "SELECT count(), sum(length(url)) FROM phase2_pq WHERE a % 10 < 2";
                final String expectedModerate = executeWithEngine(compiler, context, QueryEngine.LEGACY, moderateSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, moderateSql, expectedModerate);
                Assert.assertEquals(6, trackingFf.openedParquetDirs.size());
                Assert.assertEquals(5L, TableScan.getGlobalCrossPartitionPrefetchCalls());
                Assert.assertEquals(5L, TableScan.getGlobalCrossPartitionAdoptedCoordinators());
                Assert.assertEquals(
                        "moderate-selectivity multi-RG Phase-2 query must trigger cross-partition Phase-2 prefetch on all 5 transitions",
                        5L,
                        TableScan.getGlobalCrossPartitionPhase2PrefetchCalls()
                );
                assertBatchIoParity(compiler, context, moderateSql, expectedModerate);

                // 4. Ultra-selective Phase-2 query:
                //    Matches ONLY 1 row (in RG 0 out of 10 RGs) in each of the 6 partitions.
                //    Phase-2 density stays < 50% (1 hit < minHits=3 per partition), so 0 Phase-2 cross-partition prefetches occur!
                final String ultraSelectiveSql = "SELECT a, url FROM phase2_pq WHERE a % 10_000 = 500 ORDER BY a";
                final String expectedSelective = executeWithEngine(compiler, context, QueryEngine.LEGACY, ultraSelectiveSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, ultraSelectiveSql, expectedSelective);
                Assert.assertEquals(
                        "ultra-selective query must issue ZERO cross-partition Phase-2 prefetches for wide late columns",
                        0L,
                        TableScan.getGlobalCrossPartitionPhase2PrefetchCalls()
                );
                Assert.assertEquals(0L, TableScan.getGlobalCrossPartitionPhase2PrefetchedRgs());
                assertBatchIoParity(compiler, context, ultraSelectiveSql, expectedSelective);

                // 5. Dict filter + ultra-selective secondary non-dict filter (both dense dict 87.5% and selective dict 12.5%):
                //    `url` is in the scan's decoded columns (no Sort RowRetention), while `a` is the second-stage
                //    predicate. Second-stage predicate column `a` MUST NOT falsely promote Phase-2 payload prefetch or
                //    warm-start `url`!
                final String dictPlusUltraDenseSql = "SELECT count(), sum(a), sum(length(url)) FROM phase2_pq WHERE sym_tag <> 'tag_0' AND a % 10_000 = 500";
                final String expectedDictPlusUltraDense = executeWithEngine(compiler, context, QueryEngine.LEGACY, dictPlusUltraDenseSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, dictPlusUltraDenseSql, expectedDictPlusUltraDense);
                Assert.assertEquals(
                        "dict filter + ultra-selective late filter (full-window stage-2) must issue ZERO Phase-2 cross-partition prefetches",
                        0L,
                        TableScan.getGlobalCrossPartitionPhase2PrefetchCalls()
                );
                Assert.assertEquals(0L, TableScan.getGlobalCrossPartitionPhase2PrefetchedRgs());
                assertBatchIoParity(compiler, context, dictPlusUltraDenseSql, expectedDictPlusUltraDense);

                final String dictPlusUltraListedSql = "SELECT count(), sum(a), sum(length(url)) FROM phase2_pq WHERE sym_tag = 'tag_4' AND a % 10_000 = 500";
                final String expectedDictPlusUltraListed = executeWithEngine(compiler, context, QueryEngine.LEGACY, dictPlusUltraListedSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, dictPlusUltraListedSql, expectedDictPlusUltraListed);
                Assert.assertEquals(
                        "selective dict filter + ultra-selective late filter (packed stage-2) must issue ZERO Phase-2 cross-partition prefetches",
                        0L,
                        TableScan.getGlobalCrossPartitionPhase2PrefetchCalls()
                );
                Assert.assertEquals(0L, TableScan.getGlobalCrossPartitionPhase2PrefetchedRgs());
                assertBatchIoParity(compiler, context, dictPlusUltraListedSql, expectedDictPlusUltraListed);

                // 6. Dense -> 0%-selectivity -> 1-stray-hit warm-sparse-start decay regression:
                //    P0 dense (promotes Phase-2 for P1); P1 has 0% match (Phase-2 for P2 was already prefetched with
                //    warmStart=true while finishing P1); on P2 claim, hasDenseSparsePrefetch decays to false AND
                //    setWarmSparseStart(false) clears stale warmStart so P2's single stray hit at RG 0 does NOT
                //    re-promote Phase-2 for P3 (total Phase-2 cross-partition calls == 2, never 3).
                engine.execute(
                        """
                                CREATE TABLE decay_pq (
                                    ts TIMESTAMP,
                                    k INT,
                                    url VARCHAR
                                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""",
                        context
                );
                // Day 1 (P0): 100% match (10 RGs, k=1 on every row)
                engine.execute(
                        "INSERT INTO decay_pq "
                                + "SELECT ('2024-02-01'::TIMESTAMP + (x - 1) * 8_000_000L)::TIMESTAMP, 1, "
                                + "rpad('d1_' || x::VARCHAR, 128, 'a') FROM long_sequence(10_000)",
                        context
                );
                // Day 2 (P1): 0% match (k=0 on every row; non-pruned by adding one k=2? No, k % 2 = 1 avoids RG stats pruning!)
                engine.execute(
                        "INSERT INTO decay_pq "
                                + "SELECT ('2024-02-02'::TIMESTAMP + (x - 1) * 8_000_000L)::TIMESTAMP, 2, "
                                + "rpad('d2_' || x::VARCHAR, 128, 'b') FROM long_sequence(10_000)",
                        context
                );
                // Day 3 (P2): 1 stray matching row in RG 0 only (x=500 -> k=1, all other rows -> k=2)
                engine.execute(
                        "INSERT INTO decay_pq "
                                + "SELECT ('2024-02-03'::TIMESTAMP + (x - 1) * 8_000_000L)::TIMESTAMP, "
                                + "CASE WHEN x = 500 THEN 1 ELSE 2 END, "
                                + "rpad('d3_' || x::VARCHAR, 128, 'c') FROM long_sequence(10_000)",
                        context
                );
                // Day 4 (P3): 0% match (k=2 on every row) + tail day 5 so days 1..4 all convert to Parquet
                engine.execute(
                        "INSERT INTO decay_pq "
                                + "SELECT ('2024-02-04'::TIMESTAMP + (x - 1) * 8_000_000L)::TIMESTAMP, 2, "
                                + "rpad('d4_' || x::VARCHAR, 128, 'd') FROM long_sequence(10_000)",
                        context
                );
                engine.execute("INSERT INTO decay_pq VALUES ('2024-02-05T00:00:00', 0, 'tail')", context);
                engine.execute("ALTER TABLE decay_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-02-05'", context);
                engine.execute("ALTER TABLE decay_pq DROP PARTITION LIST '2024-02-05'", context);

                final String decaySql = "SELECT count(), sum(length(url)) FROM decay_pq WHERE k % 2 = 1";
                final String expectedDecay = executeWithEngine(compiler, context, QueryEngine.LEGACY, decaySql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, decaySql, expectedDecay);
                Assert.assertEquals(4, trackingFf.openedParquetDirs.size());
                Assert.assertEquals(3L, TableScan.getGlobalCrossPartitionPrefetchCalls());
                Assert.assertEquals(3L, TableScan.getGlobalCrossPartitionAdoptedCoordinators());
                Assert.assertEquals(
                        "stale isWarmSparseStart must be cleared after 0%-match P1 so P2's 1 stray hit does NOT Phase-2 prefetch P3",
                        2L,
                        TableScan.getGlobalCrossPartitionPhase2PrefetchCalls()
                );
                assertBatchIoParity(compiler, context, decaySql, expectedDecay);

                // 7. Schema evolution across Phase-2 cross-partition prefetch:
                //    ALTER COLUMN type (url VARCHAR -> STRING) + ADD COLUMN extra LONG on day 7.
                //    Older partitions resolve url via originalWriterIndex and skip missing extra cleanly!
                engine.execute("ALTER TABLE phase2_pq ALTER COLUMN url TYPE STRING", context);
                engine.execute("ALTER TABLE phase2_pq ADD COLUMN extra LONG", context);
                engine.execute(
                        "INSERT INTO phase2_pq (ts, a, sym_tag, url, extra) "
                                + "SELECT ('2024-01-07'::TIMESTAMP + (x - 1) * 8_000_000L)::TIMESTAMP, "
                                + "60_000 + x, 'tag_' || (x % 8)::VARCHAR, "
                                + "rpad('https://example.org/p7/' || x::VARCHAR, 128, 'z'), x * 3 "
                                + "FROM long_sequence(10_000)",
                        context
                );
                engine.execute("INSERT INTO phase2_pq (ts, a, sym_tag, url, extra) VALUES ('2024-01-08T00:00:00', 0, 'tail', 'tail', 0)", context);
                engine.execute("ALTER TABLE phase2_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-08'", context);
                engine.execute("ALTER TABLE phase2_pq DROP PARTITION LIST '2024-01-08'", context);

                final String evolvedPhase2FwdSql = "SELECT count(), sum(length(url)), sum(extra) FROM phase2_pq WHERE sym_tag <> 'tag_0'";
                final String expectedEvolvedFwd = executeWithEngine(compiler, context, QueryEngine.LEGACY, evolvedPhase2FwdSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, evolvedPhase2FwdSql, expectedEvolvedFwd);
                Assert.assertEquals(6L, TableScan.getGlobalCrossPartitionPhase2PrefetchCalls());
                assertBatchIoParity(compiler, context, evolvedPhase2FwdSql, expectedEvolvedFwd);

                final String evolvedPhase2BwdSql = "SELECT a, length(url), extra FROM phase2_pq WHERE sym_tag <> 'tag_0' ORDER BY ts DESC";
                final String expectedEvolvedBwd = executeWithEngine(compiler, context, QueryEngine.LEGACY, evolvedPhase2BwdSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, evolvedPhase2BwdSql, expectedEvolvedBwd);
                Assert.assertEquals(6L, TableScan.getGlobalCrossPartitionPhase2PrefetchCalls());
                assertBatchIoParity(compiler, context, evolvedPhase2BwdSql, expectedEvolvedBwd);
            });
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        }
    }

    @Test
    public void testLimitBriefTopKAndToPartitionGuardrailsNeverOverPrefetch() throws Exception {
        final PartitionOpenTrackingFilesFacade trackingFf = new PartitionOpenTrackingFilesFacade();
        final String prevMode = configuration.getBatchReadMode().getName();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        try {
            runWithTrackingFf(trackingFf, (engine, compiler, context) -> {
                createDailyParquetTable(engine, context, "guard_pq", 6, 10_000);

                // 1. Unfiltered LIMIT 5: opens ONLY partition 0, 0 cross-partition prefetches.
                final String lim5Sql = "SELECT ts, a, url FROM guard_pq LIMIT 5";
                final String expectedLim5 = executeWithEngine(compiler, context, QueryEngine.LEGACY, lim5Sql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, lim5Sql, expectedLim5);
                Assert.assertEquals(1, trackingFf.openedParquetDirs.size());
                Assert.assertTrue(trackingFf.hasOpenedDirContaining("2024-01-01"));
                Assert.assertEquals(0L, TableScan.getGlobalCrossPartitionPrefetchCalls());

                // 2. Filtered WHERE ... LIMIT 5 (isBriefDemand = true): opens ONLY partition 0, 0 cross-partition prefetches.
                final String filtLim5Sql = "SELECT ts, a, url FROM guard_pq WHERE a > 10 LIMIT 5";
                final String expectedFiltLim5 = executeWithEngine(compiler, context, QueryEngine.LEGACY, filtLim5Sql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, filtLim5Sql, expectedFiltLim5);
                Assert.assertEquals(1, trackingFf.openedParquetDirs.size());
                Assert.assertTrue(trackingFf.hasOpenedDirContaining("2024-01-01"));
                Assert.assertEquals(0L, TableScan.getGlobalCrossPartitionPrefetchCalls());

                // 3. Backward LIMIT 15_000 (1.5 partitions): opens ONLY days 6 and 5, NEVER opens day 4..1!
                final String bwdLim15kSql = "SELECT a FROM guard_pq ORDER BY ts DESC LIMIT 15_000";
                final String expectedBwdLim15k = executeWithEngine(compiler, context, QueryEngine.LEGACY, bwdLim15kSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, bwdLim15kSql, expectedBwdLim15k);
                Assert.assertEquals(2, trackingFf.openedParquetDirs.size());
                Assert.assertTrue(trackingFf.hasOpenedDirContaining("2024-01-06"));
                Assert.assertTrue(trackingFf.hasOpenedDirContaining("2024-01-05"));
                Assert.assertFalse(trackingFf.hasOpenedDirContaining("2024-01-04"));
                Assert.assertEquals(0L, TableScan.getGlobalCrossPartitionPrefetchCalls());

                // 4. Top-K ORDER BY a DESC LIMIT 10 (topKOrderBy != 0): 0 cross-partition prefetches.
                final String topKSql = "SELECT a, url FROM guard_pq ORDER BY a DESC LIMIT 10";
                final String expectedTopK = executeWithEngine(compiler, context, QueryEngine.LEGACY, topKSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, topKSql, expectedTopK);
                Assert.assertEquals(0L, TableScan.getGlobalCrossPartitionPrefetchCalls());

                // 5. FullFwd/FullBwd/CompositeAwarePartitionFrameCursor peekNextCandidatePartitionIndex
                //    and non-shared TableReader.openAndGetReadyParquetPartitionDecoder edge cases.
                try (FullFwdPartitionFrameCursor cursor = new FullFwdPartitionFrameCursor()) {
                    Assert.assertEquals(-1, cursor.peekNextCandidatePartitionIndex());
                    cursor.of(engine.getReader("guard_pq"));
                    cursor.toPartition(2);
                    Assert.assertEquals(2, cursor.peekNextCandidatePartitionIndex());
                    Assert.assertNotNull(cursor.next());
                    Assert.assertEquals(
                            "toPartition-scoped cursor must report -1 after its single partition is emitted",
                            -1,
                            cursor.peekNextCandidatePartitionIndex()
                    );
                }
                try (FullBwdPartitionFrameCursor bwdCursor = new FullBwdPartitionFrameCursor()) {
                    Assert.assertEquals(-1, bwdCursor.peekNextCandidatePartitionIndex());
                    bwdCursor.of(engine.getReader("guard_pq"));
                    Assert.assertEquals(5, bwdCursor.peekNextCandidatePartitionIndex());
                    Assert.assertNotNull(bwdCursor.next());
                    Assert.assertEquals(4, bwdCursor.peekNextCandidatePartitionIndex());
                }
                try (CompositeAwarePartitionFrameCursor compCursor = new CompositeAwarePartitionFrameCursor()) {
                    Assert.assertEquals(-1, compCursor.peekNextCandidatePartitionIndex());
                    final FullFwdPartitionFrameCursor delegate = new FullFwdPartitionFrameCursor();
                    delegate.of(engine.getReader("guard_pq"));
                    compCursor.of(delegate, false);
                    Assert.assertEquals(0, compCursor.peekNextCandidatePartitionIndex());
                    Assert.assertNotNull(compCursor.next());
                    Assert.assertEquals(1, compCursor.peekNextCandidatePartitionIndex());
                }
                // Non-shared TableReader.openAndGetReadyParquetPartitionDecoder cold open + bounds checks.
                resetCold(engine, trackingFf);
                try (TableReader reader = engine.getReader("guard_pq")) {
                    Assert.assertNull(reader.openAndGetReadyParquetPartitionDecoder(-1));
                    Assert.assertNull(reader.openAndGetReadyParquetPartitionDecoder(reader.getPartitionCount()));
                    Assert.assertNull(reader.getReadyParquetPartitionDecoder(0));
                    final ParquetPartitionDecoder coldDecoder = reader.openAndGetReadyParquetPartitionDecoder(0);
                    Assert.assertNotNull(coldDecoder);
                    Assert.assertTrue(coldDecoder.isMmapBacked());
                    Assert.assertSame(coldDecoder, reader.openAndGetReadyParquetPartitionDecoder(0));
                }
            });
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        }
    }

    @Test
    public void testMixedNativeParquetEmptyPartitionsSharedSnapshotCancelFaultInjectionAndRewind() throws Exception {
        final AtomicBoolean failDay4Open = new AtomicBoolean();
        final PartitionOpenTrackingFilesFacade faultFf = new PartitionOpenTrackingFilesFacade() {
            @Override
            public long openRO(LPSZ name) {
                final String p = Utf8s.stringFromUtf8Bytes(name.ptr(), name.ptr() + name.size());
                if (failDay4Open.get() && p.contains("2024-01-04") && p.endsWith(Files.SEPARATOR + TableUtils.PARQUET_PARTITION_NAME)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        final String prevMode = configuration.getBatchReadMode().getName();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        try {
            runWithTrackingFf(faultFf, (engine, compiler, context) -> {
                // Create 6 daily partitions:
                //   day 1: Parquet
                //   day 2: Native
                //   day 3: Dropped (gap)
                //   day 4: Parquet
                //   day 5: Parquet
                //   day 6: Native
                engine.execute(
                        """
                                CREATE TABLE mixed_pq (
                                    ts TIMESTAMP,
                                    a LONG,
                                    url VARCHAR
                                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""",
                        context
                );
                for (int day = 1; day <= 6; day++) {
                    final long base = (day - 1L) * 10_000L;
                    engine.execute(
                            "INSERT INTO mixed_pq "
                                    + "SELECT ('2024-01-0" + day + "'::TIMESTAMP + (x - 1) * 8_000_000L)::TIMESTAMP, "
                                    + base + " + x, "
                                    + "rpad('m" + day + "_' || x::VARCHAR, 96, 'm') "
                                    + "FROM long_sequence(10_000)",
                            context
                    );
                }
                engine.execute("ALTER TABLE mixed_pq DROP PARTITION LIST '2024-01-03'", context);
                engine.execute("ALTER TABLE mixed_pq CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-04', '2024-01-05'", context);

                // 1. Forward & backward scan across mixed Native + Parquet partitions:
                final String mixedFwdSql = "SELECT count(), sum(a) FROM mixed_pq";
                final String expectedMixedFwd = executeWithEngine(compiler, context, QueryEngine.LEGACY, mixedFwdSql);
                resetCold(engine, faultFf);
                assertBatchMmapEquals(compiler, context, mixedFwdSql, expectedMixedFwd);
                // Day 4 -> Day 5 is a Parquet -> Parquet transition so it cross-partition prefetches & adopts once!
                Assert.assertEquals(1L, TableScan.getGlobalCrossPartitionPrefetchCalls());
                Assert.assertEquals(1L, TableScan.getGlobalCrossPartitionAdoptedCoordinators());
                assertBatchIoParity(compiler, context, mixedFwdSql, expectedMixedFwd);
                assertBatchQueryReturns(engine, context, mixedFwdSql, expectedMixedFwd);

                final String mixedBwdSql = "SELECT a FROM mixed_pq ORDER BY ts DESC";
                final String expectedMixedBwd = executeWithEngine(compiler, context, QueryEngine.LEGACY, mixedBwdSql);
                resetCold(engine, faultFf);
                assertBatchMmapEquals(compiler, context, mixedBwdSql, expectedMixedBwd);
                // Backward: Day 5 -> Day 4 is Parquet -> Parquet transition!
                Assert.assertEquals(1L, TableScan.getGlobalCrossPartitionPrefetchCalls());
                Assert.assertEquals(1L, TableScan.getGlobalCrossPartitionAdoptedCoordinators());
                assertBatchIoParity(compiler, context, mixedBwdSql, expectedMixedBwd);

                // 2. Concurrent shared-snapshot scan (UNION ALL + self-join on cold reader with 4 workers):
                final String unionSql = "SELECT count(), sum(a) FROM ("
                        + "SELECT a FROM mixed_pq WHERE ts >= '2024-01-01' "
                        + "UNION ALL "
                        + "SELECT a FROM mixed_pq WHERE ts >= '2024-01-01'"
                        + ")";
                final String expectedUnion = executeWithEngine(compiler, context, QueryEngine.LEGACY, unionSql);
                resetCold(engine, faultFf);
                assertBatchMmapEquals(compiler, context, unionSql, expectedUnion);
                assertBatchIoParity(compiler, context, unionSql, expectedUnion);

                // 3. Repeated execution / toTop() re-scan on the same compiled RecordCursorFactory:
                final QueryEngine prevEngine = context.getQueryEngine();
                try {
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(mixedFwdSql, context).getRecordCursorFactory()) {
                        for (int pass = 0; pass < 3; pass++) {
                            TableScan.resetGlobalInitialPrefetchCounters();
                            MmapPrefetchCoordinator.resetGlobalCounters();
                            final StringSink out = new StringSink();
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                // Drain twice via toTop() on the same cursor to verify rewind clears pendingPrefetchCoord cleanly.
                                for (int rewind = 0; rewind < 2; rewind++) {
                                    out.clear();
                                    CursorPrinter.println(factory.getMetadata(), out);
                                    while (cursor.hasNext()) {
                                        CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), out);
                                    }
                                    TestUtils.assertEquals(expectedMixedFwd, out);
                                    cursor.toTop();
                                }
                            }
                            Assert.assertEquals(2L, TableScan.getGlobalCrossPartitionPrefetchCalls());
                            Assert.assertEquals(2L, TableScan.getGlobalCrossPartitionAdoptedCoordinators());
                        }
                    }
                } finally {
                    context.setQueryEngine(prevEngine);
                }

                // 4. Mid-scan cancellation via AtomicBooleanCircuitBreaker: zero leaks & subsequent query succeeds!
                final AtomicBoolean cancelTripped = new AtomicBoolean(false);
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
                            throw CairoException.queryCancelled();
                        }
                        super.statefulThrowExceptionIfTrippedNoThrottle();
                    }
                };
                final SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 4);
                cancelCtx.with(context.getSecurityContext(), null, null, -1, cb);
                cancelCtx.setQueryEngine(QueryEngine.BATCH);
                resetCold(engine, faultFf);
                try (RecordCursorFactory factory = compiler.compile("SELECT a, url FROM mixed_pq", cancelCtx).getRecordCursorFactory()) {
                    try (RecordCursor cursor = factory.getCursor(cancelCtx)) {
                        int seen = 0;
                        while (cursor.hasNext()) {
                            cursor.getRecord();
                            if (++seen == 1_500) {
                                cancelTripped.set(true);
                                cb.cancel();
                            }
                        }
                    }
                    Assert.fail("expected cancelled query to throw CairoException");
                } catch (CairoException e) {
                    Assert.assertTrue("expected interruption exception, got: " + e.getFlyweightMessage(), e.isInterruption());
                }
                // After cancel, a normal query still works cleanly.
                resetCold(engine, faultFf);
                assertBatchMmapEquals(compiler, context, mixedFwdSql, expectedMixedFwd);

                // 5. Fault injection on 2024-01-04/data.parquet openRO:
                //    - LIMIT 5 (stays on day 1) and interval WHERE ts < '2024-01-04' succeed cleanly!
                //    - Full scan reaching day 4 surfaces the real CairoException cleanly with zero leaks!
                failDay4Open.set(true);
                try {
                    resetCold(engine, faultFf);
                    final String ivSafeSql = "SELECT count(), sum(a) FROM mixed_pq WHERE ts < '2024-01-04'";
                    final String expectedIvSafe = "count\tsum\n20000\t200010000\n";
                    assertBatchMmapEquals(compiler, context, ivSafeSql, expectedIvSafe);

                    resetCold(engine, faultFf);
                    final QueryEngine saved = context.getQueryEngine();
                    try {
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(mixedFwdSql, context).getRecordCursorFactory();
                             RecordCursor cursor = factory.getCursor(context)) {
                            while (cursor.hasNext()) {
                                cursor.getRecord();
                            }
                        }
                        Assert.fail("expected full scan hitting fault-injected partition to fail");
                    } catch (CairoException expected) {
                        Assert.assertFalse(expected.isInterruption());
                    } finally {
                        context.setQueryEngine(saved);
                    }
                } finally {
                    failDay4Open.set(false);
                }

                // After clearing the fault, full scan succeeds again cleanly.
                resetCold(engine, faultFf);
                assertBatchMmapEquals(compiler, context, mixedFwdSql, expectedMixedFwd);
                // Non-shared TableReader.openAndGetReadyParquetPartitionDecoder returns null for Native partition (day 2).
                try (TableReader reader = engine.getReader("mixed_pq")) {
                    Assert.assertNull(reader.openAndGetReadyParquetPartitionDecoder(1));
                }
            });
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        }
    }

    @Test
    public void testMmapPrefetchCoordinatorPrunedMaskAndRunCoalescingUnit() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<String> recordedRanges = new ObjList<>();
            final RecordingMmapDecoder decoder = new RecordingMmapDecoder(10, 1L << 20, recordedRanges);
            final MmapPrefetchCoordinator coord = new MmapPrefetchCoordinator();
            try (DirectIntList phase1Cols = new DirectIntList(4, MemoryTag.NATIVE_DEFAULT);
                 DirectIntList phase2Cols = new DirectIntList(4, MemoryTag.NATIVE_DEFAULT)) {
                phase1Cols.add(0);
                phase1Cols.add(ColumnType.LONG);
                phase2Cols.add(2);
                phase2Cols.add(ColumnType.VARCHAR);
                phase2Cols.add(3);
                phase2Cols.add(ColumnType.INT);

                // 1. Forward gapped surviving RGs [0, 1, 5, 6, 8]; pruned [2, 3, 4, 7, 9].
                MmapPrefetchCoordinator.resetGlobalCounters();
                coord.reset(10, false, false);
                coord.markPrunedRowGroup(2);
                coord.markPrunedRowGroup(3);
                coord.markPrunedRowGroup(4);
                coord.markPrunedRowGroup(7);
                coord.markPrunedRowGroup(9);

                final IntList fwdSurviving = new IntList();
                fwdSurviving.add(0);
                fwdSurviving.add(1);
                fwdSurviving.add(5);
                fwdSurviving.add(6);
                fwdSurviving.add(8);

                final int prefetchedFwd = coord.prefetchRowGroups(decoder, phase1Cols, fwdSurviving, 32L << 20);
                Assert.assertEquals(5, prefetchedFwd);
                Assert.assertEquals(3, recordedRanges.size());
                Assert.assertEquals("[0,2)fwd", recordedRanges.getQuick(0));
                Assert.assertEquals("[5,7)fwd", recordedRanges.getQuick(1));
                Assert.assertEquals("[8,9)fwd", recordedRanges.getQuick(2));

                // Subsequent prefetchForDecode on EVERY surviving RG must issue 0 duplicate calls and skip pruned RGs.
                for (int i = 0; i < fwdSurviving.size(); i++) {
                    Assert.assertEquals(0, coord.prefetchForDecode(decoder, phase1Cols, fwdSurviving.getQuick(i)));
                }
                Assert.assertEquals(3, recordedRanges.size());

                // 2. Backward gapped surviving RGs [8, 6, 5, 1, 0]; pruned [9, 7, 4, 3, 2].
                recordedRanges.clear();
                coord.reset(10, true, false);
                coord.markPrunedRowGroup(9);
                coord.markPrunedRowGroup(7);
                coord.markPrunedRowGroup(4);
                coord.markPrunedRowGroup(3);
                coord.markPrunedRowGroup(2);

                final IntList bwdSurviving = new IntList();
                bwdSurviving.add(8);
                bwdSurviving.add(6);
                bwdSurviving.add(5);
                bwdSurviving.add(1);
                bwdSurviving.add(0);

                final int prefetchedBwd = coord.prefetchRowGroups(decoder, phase1Cols, bwdSurviving, 32L << 20);
                Assert.assertEquals(5, prefetchedBwd);
                Assert.assertEquals(3, recordedRanges.size());
                Assert.assertEquals("[8,9)bwd", recordedRanges.getQuick(0));
                Assert.assertEquals("[5,7)bwd", recordedRanges.getQuick(1));
                Assert.assertEquals("[0,2)bwd", recordedRanges.getQuick(2));

                for (int i = 0; i < bwdSurviving.size(); i++) {
                    Assert.assertEquals(0, coord.prefetchForDecode(decoder, phase1Cols, bwdSurviving.getQuick(i)));
                }
                Assert.assertEquals(3, recordedRanges.size());

                // 3. Adaptive Phase-2 column-ID capture + warm sparse start:
                recordedRanges.clear();
                coord.reset(10, false, false);
                Assert.assertEquals(0, coord.prefetchForSparseDecode(decoder, phase2Cols, 0));
                Assert.assertFalse(coord.hasTriggeredSparseLookahead());
                Assert.assertEquals(0, coord.prefetchForSparseDecode(decoder, phase2Cols, 1));
                Assert.assertFalse(coord.hasTriggeredSparseLookahead());
                Assert.assertTrue(coord.prefetchForSparseDecode(decoder, phase2Cols, 2) > 0);
                Assert.assertTrue(coord.hasTriggeredSparseLookahead());

                final IntList capturedIds = new IntList();
                coord.copyDenseSparseColumnIds(capturedIds);
                Assert.assertEquals(2, capturedIds.size());
                Assert.assertEquals(102, capturedIds.getQuick(0));
                Assert.assertEquals(103, capturedIds.getQuick(1));

                // setWarmSparseStart(true) triggers on 1st hit; setWarmSparseStart(false) restores minHits=3.
                recordedRanges.clear();
                coord.reset(10, false, false);
                coord.setWarmSparseStart(true);
                Assert.assertTrue(coord.prefetchForSparseDecode(decoder, phase2Cols, 0) > 0);
                Assert.assertTrue(coord.hasTriggeredSparseLookahead());

                recordedRanges.clear();
                coord.reset(10, false, true);
                coord.setWarmSparseStart(false);
                Assert.assertEquals(0, coord.prefetchForSparseDecode(decoder, phase2Cols, 0));
                Assert.assertFalse(coord.hasTriggeredSparseLookahead());

                // prefetchForDecode never promotes Phase-2; prefetchForPayloadDecode requires >= 3 dense RG hits.
                recordedRanges.clear();
                coord.reset(10, false, false);
                coord.setPrimaryColumnSet(phase1Cols);
                coord.prefetchForDecode(decoder, phase2Cols, 0, 4, 32L << 20);
                coord.prefetchForDecode(decoder, phase2Cols, 1, 4, 32L << 20);
                coord.prefetchForDecode(decoder, phase2Cols, 2, 4, 32L << 20);
                Assert.assertFalse("plain prefetchForDecode must never promote Phase-2", coord.hasTriggeredSparseLookahead());

                recordedRanges.clear();
                coord.reset(10, false, false);
                coord.setPrimaryColumnSet(phase1Cols);
                coord.prefetchForPayloadDecode(decoder, phase2Cols, 0, 4, 32L << 20);
                Assert.assertFalse(coord.hasTriggeredSparseLookahead());
                coord.prefetchForPayloadDecode(decoder, phase2Cols, 1, 4, 32L << 20);
                Assert.assertFalse(coord.hasTriggeredSparseLookahead());
                coord.prefetchForPayloadDecode(decoder, phase2Cols, 2, 4, 32L << 20);
                Assert.assertTrue("3rd dense payload RG must promote Phase-2", coord.hasTriggeredSparseLookahead());

                // 4. Multi-word prunedRgMask (> 64 row groups: 140 RGs spanning words 0, 1, and 2), forward and backward:
                final RecordingMmapDecoder wideDecoder = new RecordingMmapDecoder(140, 1L << 18, recordedRanges);
                recordedRanges.clear();
                coord.reset(140, false, false);
                coord.setLookahead(8, 32L << 20);
                coord.markPrunedRowGroup(63);
                coord.markPrunedRowGroup(64);
                coord.markPrunedRowGroup(65);
                coord.markPrunedRowGroup(127);
                coord.markPrunedRowGroup(128);
                coord.markPrunedRowGroup(130);
                // Claiming RG 62 forward stops before pruned RG 63 (claims only [62, 63)).
                Assert.assertEquals(1, coord.prefetchForDecode(wideDecoder, phase1Cols, 62));
                Assert.assertEquals("[62,63)fwd", recordedRanges.getQuick(0));
                // Next call at RG 62 (already prefetched) skips pruned 63, 64, 65 and prefetches [66, 74).
                Assert.assertEquals(8, coord.prefetchForDecode(wideDecoder, phase1Cols, 62));
                Assert.assertEquals("[66,74)fwd", recordedRanges.getQuick(1));
                // Word-2 boundary: RG 126 stops before pruned 127, then skips 127 & 128 to claim [129, 130) stopping before 130!
                Assert.assertEquals(1, coord.prefetchForDecode(wideDecoder, phase1Cols, 126));
                Assert.assertEquals("[126,127)fwd", recordedRanges.getQuick(2));
                Assert.assertEquals(1, coord.prefetchForDecode(wideDecoder, phase1Cols, 126));
                Assert.assertEquals("[129,130)fwd", recordedRanges.getQuick(3));

                // Backward multi-word prunedRgMask:
                recordedRanges.clear();
                coord.reset(140, true, false);
                coord.setLookahead(8, 32L << 20);
                coord.markPrunedRowGroup(128);
                coord.markPrunedRowGroup(127);
                coord.markPrunedRowGroup(65);
                coord.markPrunedRowGroup(64);
                coord.markPrunedRowGroup(63);
                Assert.assertEquals(1, coord.prefetchForDecode(wideDecoder, phase1Cols, 129));
                Assert.assertEquals("[129,130)bwd", recordedRanges.getQuick(0));
                Assert.assertEquals(8, coord.prefetchForDecode(wideDecoder, phase1Cols, 129));
                Assert.assertEquals("[119,127)bwd", recordedRanges.getQuick(1));
                Assert.assertEquals(1, coord.prefetchForDecode(wideDecoder, phase1Cols, 66));
                Assert.assertEquals("[66,67)bwd", recordedRanges.getQuick(2));
                Assert.assertEquals(8, coord.prefetchForDecode(wideDecoder, phase1Cols, 66));
                Assert.assertEquals("[55,63)bwd", recordedRanges.getQuick(3));

                // 5. prefetchRowGroups boundary & budget guards:
                final RecordingMmapDecoder nonMmapDecoder = new RecordingMmapDecoder(10, 1L << 20, recordedRanges, false);
                final IntList emptyRgs = new IntList();
                Assert.assertEquals(0, coord.prefetchRowGroups(nonMmapDecoder, phase1Cols, fwdSurviving, 32L << 20));
                Assert.assertEquals(0, coord.prefetchRowGroups(decoder, phase1Cols, emptyRgs, 32L << 20));
                Assert.assertEquals(0, coord.prefetchRowGroups(decoder, phase1Cols, fwdSurviving, 0, 32L << 20));
                Assert.assertEquals(0, coord.prefetchRowGroups(decoder, phase1Cols, fwdSurviving, 5, 0L));

                // Out-of-range RGs and already-prefetched RGs are skipped; byte cap stops mid-run and before next run.
                recordedRanges.clear();
                coord.reset(10, false, false);
                final IntList mixedRgs = new IntList();
                mixedRgs.add(-1);
                mixedRgs.add(0);
                mixedRgs.add(1);
                mixedRgs.add(2);
                mixedRgs.add(4);
                mixedRgs.add(99);
                // 2.5 MiB budget with 1 MiB/RG: claims [0, 2) (2 MiB), stops before RG 2 (would be 3 MiB), skips RG 4 (>0.5 MiB left).
                Assert.assertEquals(2, coord.prefetchRowGroups(decoder, phase1Cols, mixedRgs, (2L << 20) + (512L << 10)));
                Assert.assertEquals(1, recordedRanges.size());
                Assert.assertEquals("[0,2)fwd", recordedRanges.getQuick(0));
                // Re-running on already-prefetched [0, 1] + OOB -1/99 returns 0.
                final IntList alreadyCovered = new IntList();
                alreadyCovered.add(-1);
                alreadyCovered.add(0);
                alreadyCovered.add(1);
                alreadyCovered.add(99);
                Assert.assertEquals(0, coord.prefetchRowGroups(decoder, phase1Cols, alreadyCovered, 32L << 20));
            }
        });
    }

    @Test
    public void testEdgeCasesUnpartitionedEmptySinglePartitionTruncateAlterOffsetAndOom() throws Exception {
        final PartitionOpenTrackingFilesFacade trackingFf = new PartitionOpenTrackingFilesFacade();
        final String prevMode = configuration.getBatchReadMode().getName();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        try {
            runWithTrackingFf(trackingFf, (engine, compiler, context) -> {
                // 1. Unpartitioned table (PARTITION BY NONE): exact parity, 0 cross-partition prefetches.
                engine.execute("CREATE TABLE unpart_t (ts TIMESTAMP, a LONG, url VARCHAR)", context);
                engine.execute(
                        "INSERT INTO unpart_t SELECT ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP, x, 'u_' || x::VARCHAR FROM long_sequence(2_500)",
                        context
                );
                final String unpartSql = "SELECT count(), sum(a) FROM unpart_t WHERE a > 100";
                final String expectedUnpart = executeWithEngine(compiler, context, QueryEngine.LEGACY, unpartSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, unpartSql, expectedUnpart);
                Assert.assertEquals(0L, TableScan.getGlobalCrossPartitionPrefetchCalls());
                assertBatchIoParity(compiler, context, unpartSql, expectedUnpart);

                // 2. Empty 0-row partitioned table: exact parity, 0 cross-partition prefetches.
                engine.execute("CREATE TABLE empty_pq (ts TIMESTAMP, a LONG, url VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
                final String emptySql = "SELECT count(), sum(a) FROM empty_pq";
                final String expectedEmpty = executeWithEngine(compiler, context, QueryEngine.LEGACY, emptySql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, emptySql, expectedEmpty);
                Assert.assertEquals(0L, TableScan.getGlobalCrossPartitionPrefetchCalls());
                assertBatchIoParity(compiler, context, emptySql, expectedEmpty);

                // 3. Single-partition Parquet table + compiled factory reuse across TRUNCATE TABLE & ALTER TABLE:
                createDailyParquetTable(engine, context, "single_pq", 1, 5_000);
                final String singleSql = "SELECT count(), sum(a) FROM single_pq";
                final String expectedSingle = executeWithEngine(compiler, context, QueryEngine.LEGACY, singleSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, singleSql, expectedSingle);
                Assert.assertEquals(0L, TableScan.getGlobalCrossPartitionPrefetchCalls());
                assertBatchIoParity(compiler, context, singleSql, expectedSingle);

                final QueryEngine prevEng = context.getQueryEngine();
                try {
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(singleSql, context).getRecordCursorFactory()) {
                        engine.execute("TRUNCATE TABLE single_pq", context);
                        resetCold(engine, trackingFf);
                        final StringSink afterTrunc = new StringSink();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            CursorPrinter.println(factory.getMetadata(), afterTrunc);
                            while (cursor.hasNext()) {
                                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), afterTrunc);
                            }
                        }
                        TestUtils.assertEquals("count\tsum\n0\tnull\n", afterTrunc);

                        // Re-populate with 2 Parquet partitions under the same schema and reuse the SAME factory!
                        engine.execute(
                                "INSERT INTO single_pq "
                                        + "SELECT ('2024-03-01'::TIMESTAMP + (x - 1) * 8_000_000L)::TIMESTAMP, x, 'tag_1', 'u' FROM long_sequence(2_000)",
                                context
                        );
                        engine.execute(
                                "INSERT INTO single_pq "
                                        + "SELECT ('2024-03-02'::TIMESTAMP + (x - 1) * 8_000_000L)::TIMESTAMP, 2_000 + x, 'tag_2', 'u' FROM long_sequence(2_000)",
                                context
                        );
                        engine.execute("INSERT INTO single_pq VALUES ('2024-03-03T00:00:00', 0, 't', 'u')", context);
                        engine.execute("ALTER TABLE single_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-03-03'", context);
                        engine.execute("ALTER TABLE single_pq DROP PARTITION LIST '2024-03-03'", context);

                        final String expectedAfterReload = executeWithEngine(compiler, context, QueryEngine.LEGACY, singleSql);
                        resetCold(engine, trackingFf);
                        final StringSink afterReload = new StringSink();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            CursorPrinter.println(factory.getMetadata(), afterReload);
                            while (cursor.hasNext()) {
                                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), afterReload);
                            }
                        }
                        TestUtils.assertEquals(expectedAfterReload, afterReload);
                        Assert.assertEquals(1L, TableScan.getGlobalCrossPartitionPrefetchCalls());
                        Assert.assertEquals(1L, TableScan.getGlobalCrossPartitionAdoptedCoordinators());

                        // After ALTER TABLE ADD COLUMN, reusing the stale factory must throw TableReferenceOutOfDateException
                        // with zero leaks, and a freshly compiled query succeeds cleanly across old + new partitions.
                        engine.execute("ALTER TABLE single_pq ADD COLUMN added LONG", context);
                        try (RecordCursor ignored = factory.getCursor(context)) {
                            Assert.fail("expected TableReferenceOutOfDateException after ALTER TABLE ADD COLUMN");
                        } catch (TableReferenceOutOfDateException expected) {
                            // Expected when table metadata version advances.
                        }
                    }
                    final String afterAlterSql = "SELECT count(), sum(a), sum(added) FROM single_pq";
                    final String expectedAfterAlter = executeWithEngine(compiler, context, QueryEngine.LEGACY, afterAlterSql);
                    resetCold(engine, trackingFf);
                    assertBatchMmapEquals(compiler, context, afterAlterSql, expectedAfterAlter);
                } finally {
                    context.setQueryEngine(prevEng);
                }

                // 4. Mixed small Native + Parquet partitions (>= 36 hourly partitions, triggering COALESCE_MIN_PARTITIONS)
                //    with OFFSET (LIMIT 500, 100_000 -> skipLeft > 0): draining leading small native partitions into
                //    Parquet partitions must never open Parquet partitions under synchronized(MorselScheduler).
                engine.execute(
                        """
                                CREATE TABLE coal_off_pq (
                                    ts TIMESTAMP,
                                    a LONG,
                                    url VARCHAR
                                ) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL""",
                        context
                );
                // 36 hourly partitions of 100 rows each = 3_600 rows; partitions 0..9 stay Native (1_000 rows),
                // partitions 10..34 convert to Parquet, partition 35 stays Native.
                engine.execute(
                        "INSERT INTO coal_off_pq "
                                + "SELECT ('2024-04-01'::TIMESTAMP + ((x - 1) / 100) * 3_600_000_000L + ((x - 1) % 100) * 1_000L)::TIMESTAMP, "
                                + "x, 'co_' || x::VARCHAR FROM long_sequence(3_600)",
                        context
                );
                engine.execute(
                        "ALTER TABLE coal_off_pq CONVERT PARTITION TO PARQUET WHERE ts >= '2024-04-01T10:00:00' AND ts < '2024-04-02T11:00:00'",
                        context
                );
                final String offsetSql = "SELECT a, url FROM coal_off_pq LIMIT 1_050, 100_000";
                final String expectedOffset = executeWithEngine(compiler, context, QueryEngine.LEGACY, offsetSql);
                resetCold(engine, trackingFf);
                assertBatchMmapEquals(compiler, context, offsetSql, expectedOffset);
                assertBatchIoParity(compiler, context, offsetSql, expectedOffset);

                // 5. MemoryTracker OOM fault injection on ParquetFilterState.collectPrefetchRowGroups:
                //    Must catch OOM gracefully, return 0 surviving RGs, and leave zero native memory leaks.
                try (TableReader reader = engine.getReader("single_pq");
                     TightTestTracker tightTracker = new TightTestTracker(1)) {
                    final ParquetPartitionDecoder pqDecoder = reader.openAndGetReadyParquetPartitionDecoder(0);
                    Assert.assertNotNull(pqDecoder);
                    final PushdownFilterCondition cond = new PushdownFilterCondition(
                            "a",
                            reader.getMetadata().getWriterIndex(1),
                            ColumnType.LONG,
                            PushdownFilterCondition.OP_GT
                    );
                    cond.addValueFunction(LongConstant.newInstance(100));
                    final ObjList<PushdownFilterCondition> conds = new ObjList<>();
                    conds.add(cond);
                    final ParquetFilterState filterState = new ParquetFilterState(conds);
                    try {
                        filterState.open(conds, tightTracker);
                        final IntList outRgs = new IntList();
                        Assert.assertEquals(
                                "OOM during speculative prefetch filter prep must return 0 cleanly",
                                0,
                                filterState.collectPrefetchRowGroups(pqDecoder.metadata(), false, 16, null, ColumnType.TIMESTAMP_MICRO, outRgs)
                        );
                        Assert.assertEquals(0, outRgs.size());
                    } finally {
                        CairoException.rethrowCleanupFailure(filterState.releaseExecution(null, true));
                        cond.close();
                    }
                }
            });
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        }
    }

    private static void createDailyParquetTable(
            CairoEngine engine,
            SqlExecutionContext context,
            String tableName,
            int dayCount,
            int rowsPerDay
    ) throws Exception {
        engine.execute(
                "CREATE TABLE " + tableName + " ("
                        + "ts TIMESTAMP, "
                        + "a LONG, "
                        + "sym_tag VARCHAR PARQUET(RLE_DICTIONARY), "
                        + "url VARCHAR"
                        + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                context
        );
        for (int day = 1; day <= dayCount; day++) {
            final long base = (day - 1L) * rowsPerDay;
            engine.execute(
                    "INSERT INTO " + tableName + " "
                            + "SELECT ('2024-01-0" + day + "'::TIMESTAMP + (x - 1) * 8_000_000L)::TIMESTAMP, "
                            + base + " + x, "
                            + "CASE WHEN x = 500 THEN 'rare_d" + day + "' ELSE 'tag_' || (x % 8)::VARCHAR END::VARCHAR, "
                            + "rpad('https://example.org/p" + day + "/' || x::VARCHAR, 128, 'u') "
                            + "FROM long_sequence(" + rowsPerDay + ")",
                    context
            );
        }
        // Append a 1-row tail partition so the last active day (dayCount) can also be converted to Parquet, then drop the tail.
        final int tailDay = dayCount + 1;
        engine.execute(
                "INSERT INTO " + tableName + " VALUES ('2024-01-0" + tailDay + "T00:00:00', 0, 'tail', 'tail')",
                context
        );
        engine.execute("ALTER TABLE " + tableName + " CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-0" + tailDay + "'", context);
        engine.execute("ALTER TABLE " + tableName + " DROP PARTITION LIST '2024-01-0" + tailDay + "'", context);
    }

    private static void resetCold(CairoEngine engine, PartitionOpenTrackingFilesFacade trackingFf) {
        engine.releaseAllReaders();
        trackingFf.reset();
        MmapPrefetchCoordinator.resetGlobalCounters();
        TableScan.resetGlobalInitialPrefetchCounters();
    }

    private static String executeWithEngine(
            SqlCompiler compiler,
            SqlExecutionContext context,
            QueryEngine engineMode,
            String sql
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(engineMode);
            final StringSink out = new StringSink();
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                CursorPrinter.println(factory.getMetadata(), out);
                while (cursor.hasNext()) {
                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), out);
                }
            }
            return out.toString();
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void assertBatchMmapEquals(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws Exception {
        final String actual = executeWithEngine(compiler, context, QueryEngine.BATCH, sql);
        TestUtils.assertEquals(expected, actual);
    }

    private void assertBatchIoParity(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws Exception {
        final String prevMode = configuration.getBatchReadMode().getName();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        try {
            final String actual = executeWithEngine(compiler, context, QueryEngine.BATCH, sql);
            TestUtils.assertEquals(expected, actual);
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
        }
    }

    private void assertBatchQueryReturns(
            CairoEngine engine,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            assertQuery(sql)
                    .noLeakCheck()
                    .withEngine(engine)
                    .withContext(context)
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .returns(expected);
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private void runWithTrackingFf(
            PartitionOpenTrackingFilesFacade trackingFf,
            CustomisableRunnable task
    ) throws Exception {
        runWithTrackingFf(trackingFf, 4, task);
    }

    private void runWithTrackingFf(
            PartitionOpenTrackingFilesFacade trackingFf,
            int workerCount,
            CustomisableRunnable task
    ) throws Exception {
        final CairoConfiguration cfgWithTrackingFf = new CairoConfigurationWrapper(configuration) {
            @Override
            public FilesFacade getFilesFacade() {
                return trackingFf;
            }
        };
        runParallel(
                new TestWorkerPool("batch-cross-prefetch", workerCount, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                cfgWithTrackingFf,
                task
        );
    }

    private static final class TightTestTracker extends MemoryTracker {
        TightTestTracker(long limitBytes) {
            if (limitBytes > 0) {
                Unsafe.putLongVolatile(nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, limitBytes);
            }
        }

        @Override
        public void close() {
            if (nativeAddress() != 0) {
                destroyNativeBlock();
            }
        }

        @Override
        public long getQueryId() {
            return 1;
        }

        @Override
        public MemoryTrackerWorkload getWorkload() {
            return MemoryTrackerWorkload.MAT_VIEW_REFRESH;
        }
    }

    private static class PartitionOpenTrackingFilesFacade extends TestFilesFacadeImpl {
        final Set<String> openedParquetDirs = ConcurrentHashMap.newKeySet();

        @Override
        public long openRO(LPSZ name) {
            final long fd = super.openRO(name);
            if (fd > -1) {
                final String p = Utf8s.stringFromUtf8Bytes(name.ptr(), name.ptr() + name.size());
                if (p.endsWith(Files.SEPARATOR + TableUtils.PARQUET_PARTITION_NAME)) {
                    openedParquetDirs.add(p);
                }
            }
            return fd;
        }

        boolean hasOpenedDirContaining(String fragment) {
            for (String p : openedParquetDirs) {
                if (p.contains(fragment)) {
                    return true;
                }
            }
            return false;
        }

        void reset() {
            openedParquetDirs.clear();
        }
    }

    private static final class RecordingMmapDecoder implements ParquetDecoder {
        private final boolean isMmapBacked;
        private final ObjList<String> recordedRanges;
        private final long rgBytes;
        private final int rgCount;

        private RecordingMmapDecoder(int rgCount, long rgBytes, ObjList<String> recordedRanges) {
            this(rgCount, rgBytes, recordedRanges, true);
        }

        private RecordingMmapDecoder(int rgCount, long rgBytes, ObjList<String> recordedRanges, boolean isMmapBacked) {
            this.rgCount = rgCount;
            this.rgBytes = rgBytes;
            this.recordedRanges = recordedRanges;
            this.isMmapBacked = isMmapBacked;
        }

        @Override
        public int decodeRowGroup(RowGroupBuffers buffers, DirectIntList columns, int rowGroup, int rowLo, int rowHi) {
            return 0;
        }

        @Override
        public void decodeRowGroupWithRowFilter(
                RowGroupBuffers buffers,
                int columnOffset,
                DirectIntList columns,
                int rowGroup,
                int rowLo,
                int rowHi,
                long filteredRowsAddr,
                long filteredRowsCount
        ) {
        }

        @Override
        public void decodeRowGroupWithRowFilterFillNulls(
                RowGroupBuffers buffers,
                int columnOffset,
                DirectIntList columns,
                int rowGroup,
                int rowLo,
                int rowHi,
                DirectLongList filteredRows
        ) {
        }

        @Override
        public void decodeRowGroupWithRowFilterFillNulls(
                RowGroupBuffers buffers,
                int columnOffset,
                DirectIntList columns,
                int rowGroup,
                int rowLo,
                int rowHi,
                long filteredRowsAddr,
                long filteredRowsCount
        ) {
        }

        @Override
        public int getColumnCount() {
            return 4;
        }

        @Override
        public int getColumnId(int columnIndex) {
            return 100 + columnIndex;
        }

        @Override
        public int getColumnType(int columnIndex) {
            return ColumnType.LONG;
        }

        @Override
        public long getFileAddr() {
            return 0x4000L;
        }

        @Override
        public long getFileSize() {
            return rgCount * rgBytes;
        }

        @Override
        public long getRowGroupColumnsCompressedBytes(int rowGroupIndex, DirectIntList columns) {
            return rgBytes;
        }

        @Override
        public int getRowGroupCount() {
            return rgCount;
        }

        @Override
        public long getRowGroupRows(int rowGroup) {
            return 1_000;
        }

        @Override
        public boolean isMmapBacked() {
            return isMmapBacked;
        }

        @Override
        public long prefetchRowGroupRange(DirectIntList columns, int rgLo, int rgHi, long maxBytes, boolean isBackward) {
            recordedRanges.add("[" + rgLo + "," + rgHi + ")" + (isBackward ? "bwd" : "fwd"));
            return Math.min((long) (rgHi - rgLo) * rgBytes, maxBytes);
        }

        @Override
        public long windowPageBytes(long allocator, DirectIntList columns, int rowGroup, int rowLo, int rowHi, ParquetDecodeProgress progress) {
            return 0;
        }
    }
}
