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

package io.questdb.test.cairo.lv;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.lv.BatchLiveViewWindowFactory;
import io.questdb.cairo.lv.LiveViewCheckpointGenerationPin;
import io.questdb.cairo.lv.LiveViewCheckpointLayout;
import io.questdb.cairo.lv.LiveViewCheckpointMetaStore;
import io.questdb.cairo.lv.LiveViewCheckpointRecoveryPhase;
import io.questdb.cairo.lv.LiveViewCheckpointRowPositionDeltaReader;
import io.questdb.cairo.lv.LiveViewCheckpointTimelineReader;
import io.questdb.cairo.lv.LiveViewCompiledPlan;
import io.questdb.cairo.lv.LiveViewFunctionSnapshot;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshHooks;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewWindow;
import io.questdb.cairo.lv.LiveViewWindowStatePlan;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.LiveViewFrameScan;
import io.questdb.griffin.batch.scan.IndexScan;
import io.questdb.griffin.engine.table.PageFrameRecordCursorFactory;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.questdb.cairo.lv.LiveViewRefreshStats.KEYED_REPLAY_SEGMENT_COUNT;
import static io.questdb.cairo.lv.LiveViewRefreshStats.OPEN_SEGMENT_COLD_KEYED_REPLAY_COUNT;
import static io.questdb.cairo.lv.LiveViewRefreshStats.OPEN_SEGMENT_KEYED_RESUME_COUNT;
import static io.questdb.cairo.lv.LiveViewRefreshStats.SPARSE_PUBLICATION_COUNT;
import static io.questdb.cairo.lv.LiveViewRefreshStats.SPARSE_PUBLICATION_FALLBACK_COUNT;

/**
 * Deterministic regression tests for batch live-view keyed replay, anchored window state fusion,
 * subquery predicate filters, compile-error handling, corrupt checkpoint page rejection, and
 * VWEMA sub-unit time constant validation.
 */
public class LiveViewBatchFixesTest extends AbstractLiveViewTest {

    @Test
    public void testCorruptCheckpointPagesThrowTimelineInvalidForRangeExtremumAndValueRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('2026-01-01T00:00:01.000000Z', 1, 10.0),
                    ('2026-01-01T00:00:02.000000Z', 1, 25.0),
                    ('2026-01-01T00:00:03.000000Z', 1, 15.0),
                    ('2026-01-01T00:00:04.000000Z', 1, 20.0)
                    """);
            drainWalQueue();

            // 1. RANGE extremum: corrupt dequeSize (< 0, > rebuiltSize), frameSize (< 0), and deque value word.
            final String rangeSql = "SELECT ts, max(x) OVER (PARTITION BY k ORDER BY ts "
                    + "RANGE BETWEEN '10' SECOND PRECEDING AND CURRENT ROW) m FROM base";
            final byte[] rangeValid = snapshotBatchWindowFunction(rangeSql);
            final int rangeStateOffset = findFirstPartitionStateOffset(rangeValid);

            // Corrupt frameSize = -1 (offset + 0)
            final byte[] badRangeFrame = rangeValid.clone();
            putLongLE(badRangeFrame, rangeStateOffset, -1L);
            assertBatchSnapshotRestoreThrowsTimelineInvalid(rangeSql, badRangeFrame);

            // Corrupt dequeSize = -1 (offset + 16)
            final byte[] badRangeDequeNeg = rangeValid.clone();
            putLongLE(badRangeDequeNeg, rangeStateOffset + 2 * Long.BYTES, -1L);
            assertBatchSnapshotRestoreThrowsTimelineInvalid(rangeSql, badRangeDequeNeg);

            // Corrupt dequeSize = 999 (offset + 16)
            final byte[] badRangeDequeLarge = rangeValid.clone();
            putLongLE(badRangeDequeLarge, rangeStateOffset + 2 * Long.BYTES, 999L);
            assertBatchSnapshotRestoreThrowsTimelineInvalid(rangeSql, badRangeDequeLarge);

            // Corrupt a trailing deque value word (last 8 bytes of the page)
            final byte[] badRangeDequeValue = rangeValid.clone();
            putLongLE(badRangeDequeValue, badRangeDequeValue.length - Long.BYTES, Double.doubleToRawLongBits(9999.0));
            assertBatchSnapshotRestoreThrowsTimelineInvalid(rangeSql, badRangeDequeValue);

            // 2. ROWS first_value RESPECT NULLS: corrupt next (< 0, >= capacity) and count (> capacity).
            final String rowsRespectSql = "SELECT ts, first_value(x) OVER (PARTITION BY k ORDER BY ts "
                    + "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) fv FROM base";
            final byte[] rowsRespectValid = snapshotBatchWindowFunction(rowsRespectSql);
            final int rowsRespectOffset = findFirstPartitionStateOffset(rowsRespectValid);

            final byte[] badRowsNextNeg = rowsRespectValid.clone();
            putLongLE(badRowsNextNeg, rowsRespectOffset, -1L);
            assertBatchSnapshotRestoreThrowsTimelineInvalid(rowsRespectSql, badRowsNextNeg);

            final byte[] badRowsNextHigh = rowsRespectValid.clone();
            putLongLE(badRowsNextHigh, rowsRespectOffset, 100L);
            assertBatchSnapshotRestoreThrowsTimelineInvalid(rowsRespectSql, badRowsNextHigh);

            final byte[] badRowsCount = rowsRespectValid.clone();
            putLongLE(badRowsCount, rowsRespectOffset + Long.BYTES, 99L);
            assertBatchSnapshotRestoreThrowsTimelineInvalid(rowsRespectSql, badRowsCount);

            // 3. ROWS first_value IGNORE NULLS: corrupt cached slot (> capacity).
            final String rowsIgnoreSql = "SELECT ts, first_value(x) IGNORE NULLS OVER (PARTITION BY k ORDER BY ts "
                    + "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) fv FROM base";
            final byte[] rowsIgnoreValid = snapshotBatchWindowFunction(rowsIgnoreSql);
            final int rowsIgnoreOffset = findFirstPartitionStateOffset(rowsIgnoreValid);

            final byte[] badRowsIgnoreSlot = rowsIgnoreValid.clone();
            putLongLE(badRowsIgnoreSlot, rowsIgnoreOffset + Long.BYTES, 99L);
            assertBatchSnapshotRestoreThrowsTimelineInvalid(rowsIgnoreSql, badRowsIgnoreSlot);
        });
    }

    @Test
    public void testFusedMultiCallAnchoredWindowUsesSingleMapAndMatchesOracle() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 8);
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_MAP_FUSION_ENABLED, "true");
        assertMemoryLeak(() -> {
            selectEngine(QueryEngine.BATCH);
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL CAPACITY 64, v DOUBLE, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('2026-01-01T00:01:00.000000Z', 'a', 10.5, 100),
                    ('2026-01-01T00:02:00.000000Z', 'a', -0.0, -50),
                    ('2026-01-01T00:03:00.000000Z', 'a', 0.0, NULL),
                    ('2026-01-01T00:04:00.000000Z', 'a', NULL, 9223372036854775807),
                    ('2026-01-01T00:05:00.000000Z', 'b', NULL, NULL),
                    ('2026-01-01T00:06:00.000000Z', 'b', NULL, NULL),
                    ('2026-01-01T00:07:00.000000Z', 'c', 1e16, -9223372036854775807),
                    ('2026-01-01T00:08:00.000000Z', 'c', 1.0, 25),
                    ('2026-01-01T00:09:00.000000Z', 'c', 1.0, 30),
                    ('2026-01-01T00:10:00.000000Z', NULL, 42.25, 7)
                    """);
            drainWalQueue();

            final String viewSelect = """
                    SELECT ts, sym, v, x,
                        min(v) OVER w AS min_v,
                        max(v) OVER w AS max_v,
                        min(x) OVER w AS min_x,
                        max(x) OVER w AS max_x,
                        sum(x) OVER w AS sum_x,
                        count(v) OVER w AS cnt_v,
                        avg(v) OVER w AS avg_v,
                        ksum(v) OVER w AS ksum_v,
                        stddev_samp(v) OVER w AS sd_samp,
                        stddev_pop(v) OVER w AS sd_pop,
                        var_samp(v) OVER w AS var_samp,
                        var_pop(v) OVER w AS var_pop,
                        count(*) OVER w AS cnt_all,
                        count(sym) OVER w AS cnt_sym,
                        row_number() OVER w AS rn
                    FROM base
                    WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')
                    """;
            final String oracleSql = """
                    SELECT ts, sym, v, x,
                        min(v) OVER w AS min_v,
                        max(v) OVER w AS max_v,
                        min(x) OVER w AS min_x,
                        max(x) OVER w AS max_x,
                        sum(x) OVER w AS sum_x,
                        count(v) OVER w AS cnt_v,
                        avg(v) OVER w AS avg_v,
                        ksum(v) OVER w AS ksum_v,
                        stddev_samp(v) OVER w AS sd_samp,
                        stddev_pop(v) OVER w AS sd_pop,
                        var_samp(v) OVER w AS var_samp,
                        var_pop(v) OVER w AS var_pop,
                        count(*) OVER w AS cnt_all,
                        count(sym) OVER w AS cnt_sym,
                        row_number() OVER w AS rn
                    FROM (SELECT ts, sym, v, x, timestamp_floor('1d', ts) AS bucket FROM base)
                    WINDOW w AS (PARTITION BY sym, bucket ORDER BY ts)
                    """;

            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSelect);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);

                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertTrue("expected batch plan", instance.getCompiledPlan().isBatch());
                assertAllFunctionsFusedIntoAnchorMap(instance);
                assertNoRefreshFaults("lv");
                assertOracleEqualsView(oracleSql, "lv");

                // Incremental forward rows including first non-null for 'b', special doubles, and next day anchor crossing.
                execute("""
                        INSERT INTO base VALUES
                        ('2026-01-01T00:11:00.000000Z', 'b', 3.5, 11),
                        ('2026-01-01T00:12:00.000000Z', 'a', -100.25, 5),
                        ('2026-01-01T00:13:00.000000Z', NULL, 8.75, NULL),
                        ('2026-01-02T00:01:00.000000Z', 'a', 1.25, 9),
                        ('2026-01-02T00:02:00.000000Z', 'b', NULL, 12),
                        ('2026-01-02T00:03:00.000000Z', 'd', 7.5, -3)
                        """);
                drainWalQueue();
                driveRefreshToQuiescence(job);
                assertAllFunctionsFusedIntoAnchorMap(instance);
                assertNoRefreshFaults("lv");
                assertOracleEqualsView(oracleSql, "lv");
            }

            // Restart must restore from the published fused timeline root without rebuilding.
            restartLiveViews();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                final LiveViewInstance restarted = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(restarted);
                assertRestoredFromTimeline("lv", restarted);
                Assert.assertTrue(restarted.getCompiledPlan().isBatch());
                assertAllFunctionsFusedIntoAnchorMap(restarted);

                execute("""
                        INSERT INTO base VALUES
                        ('2026-01-02T00:04:00.000000Z', 'a', 2.75, 4),
                        ('2026-01-02T00:05:00.000000Z', 'b', 6.5, 8)
                        """);
                drainWalQueue();
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
                assertOracleEqualsView(oracleSql, "lv");
            }
        });
    }

    @Test
    public void testFusedMultiCallCheckpointRoundTripLegacyToBatchAndBatchToLegacy() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 4);
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_MAP_FUSION_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL CAPACITY 64, v DOUBLE, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('2026-01-01T00:01:00.000000Z', 'a', 10.0, 100),
                    ('2026-01-01T00:02:00.000000Z', 'b', NULL, 200),
                    ('2026-01-01T00:03:00.000000Z', 'a', 20.0, -50),
                    ('2026-01-01T00:04:00.000000Z', 'c', 5.5, NULL),
                    ('2026-01-01T00:05:00.000000Z', NULL, 1.5, 7)
                    """);
            drainWalQueue();

            final String viewSelect = """
                    SELECT ts, sym, v, x,
                        min(v) OVER w AS min_v,
                        max(v) OVER w AS max_v,
                        min(x) OVER w AS min_x,
                        max(x) OVER w AS max_x,
                        sum(x) OVER w AS sum_x,
                        count(v) OVER w AS cnt_v,
                        ksum(v) OVER w AS ksum_v,
                        stddev_samp(v) OVER w AS sd_v,
                        count(sym) OVER w AS cnt_sym
                    FROM base
                    WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')
                    """;
            final String oracleSql = """
                    SELECT ts, sym, v, x,
                        min(v) OVER w AS min_v,
                        max(v) OVER w AS max_v,
                        min(x) OVER w AS min_x,
                        max(x) OVER w AS max_x,
                        sum(x) OVER w AS sum_x,
                        count(v) OVER w AS cnt_v,
                        ksum(v) OVER w AS ksum_v,
                        stddev_samp(v) OVER w AS sd_v,
                        count(sym) OVER w AS cnt_sym
                    FROM (SELECT ts, sym, v, x, timestamp_floor('1d', ts) AS bucket FROM base)
                    WINDOW w AS (PARTITION BY sym, bucket ORDER BY ts)
                    """;

            // Phase 1: Seal fused checkpoints on LEGACY.
            selectEngine(QueryEngine.LEGACY);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSelect);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                final LiveViewInstance legacyInstance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(legacyInstance);
                Assert.assertFalse(legacyInstance.getCompiledPlan().isBatch());
                assertAllFunctionsFusedIntoAnchorMap(legacyInstance);
                assertOracleEqualsView(oracleSql, "lv");
            }

            // Phase 2: Restart on BATCH -> must restore LEGACY checkpoints without rebuild, then continue and seal on BATCH.
            selectEngine(QueryEngine.BATCH);
            restartLiveViews();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                final LiveViewInstance batchInstance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(batchInstance);
                Assert.assertTrue(batchInstance.getCompiledPlan().isBatch());
                assertRestoredFromTimeline("lv", batchInstance);
                assertAllFunctionsFusedIntoAnchorMap(batchInstance);

                execute("""
                        INSERT INTO base VALUES
                        ('2026-01-01T00:06:00.000000Z', 'a', 15.0, 25),
                        ('2026-01-01T00:07:00.000000Z', 'b', 30.0, NULL),
                        ('2026-01-01T00:08:00.000000Z', 'c', 2.5, 9),
                        ('2026-01-01T00:09:00.000000Z', NULL, 4.5, 3)
                        """);
                drainWalQueue();
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
                assertOracleEqualsView(oracleSql, "lv");
            }

            // Phase 3: Restart back on LEGACY -> must restore BATCH checkpoints without rebuild, then cross anchor day.
            selectEngine(QueryEngine.LEGACY);
            restartLiveViews();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                final LiveViewInstance backOnLegacy = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(backOnLegacy);
                Assert.assertFalse(backOnLegacy.getCompiledPlan().isBatch());
                assertRestoredFromTimeline("lv", backOnLegacy);
                assertAllFunctionsFusedIntoAnchorMap(backOnLegacy);

                execute("""
                        INSERT INTO base VALUES
                        ('2026-01-01T00:10:00.000000Z', 'a', 12.0, 10),
                        ('2026-01-02T00:01:00.000000Z', 'a', 1.0, 2),
                        ('2026-01-02T00:02:00.000000Z', 'b', 3.0, 4)
                        """);
                drainWalQueue();
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
                assertOracleEqualsView(oracleSql, "lv");
            }
        });
    }

    @Test
    public void testFusedMultiCallZeroPerRowHeapAllocationOnBatch() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 100_000);
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_MAP_FUSION_ENABLED, "true");
        assertMemoryLeak(() -> {
            selectEngine(QueryEngine.BATCH);
            execute("CREATE TABLE base (ts TIMESTAMP, k LONG, v DOUBLE, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final StringBuilder insert = new StringBuilder("INSERT INTO base VALUES ");
            for (int i = 1; i <= 30; i++) {
                if (i > 1) {
                    insert.append(", ");
                }
                insert.append('(').append(i * 1_000L).append(", ").append(i % 4).append(", ")
                        .append(i % 5 == 0 ? "NULL" : Double.toString(i * 0.5)).append(", ")
                        .append(i % 6 == 0 ? "NULL" : Long.toString(i * 3L)).append(')');
            }
            execute(insert.toString());
            drainWalQueue();

            final String sql = """
                    SELECT ts,
                        min(v) OVER w AS c0,
                        max(v) OVER w AS c1,
                        min(x) OVER w AS c2,
                        max(x) OVER w AS c3,
                        sum(x) OVER w AS c4,
                        count(v) OVER w AS c5
                    FROM base
                    WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))
                    """;

            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);

                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                final LiveViewCompiledPlan plan = instance.getCompiledPlan();
                Assert.assertTrue(plan.isBatch());
                assertAllFunctionsFusedIntoAnchorMap(instance);
                final BatchLiveViewWindowFactory wf = (BatchLiveViewWindowFactory) plan.getWindowFactory();
                final LiveViewWindow anchorWindow = instance.getAnchorWindow();
                Assert.assertNotNull(anchorWindow);

                // Append rows 31..430 for steady-state fold measurement (partitions 0..3 are already warm).
                final StringBuilder more = new StringBuilder("INSERT INTO base VALUES ");
                for (int i = 31; i <= 430; i++) {
                    if (i > 31) {
                        more.append(", ");
                    }
                    more.append('(').append(i * 1_000L).append(", ").append(i % 4).append(", ")
                            .append(i % 5 == 0 ? "NULL" : Double.toString(i * 0.5)).append(", ")
                            .append(i % 6 == 0 ? "NULL" : Long.toString(i * 3L)).append(')');
                }
                execute(more.toString());
                drainWalQueue();

                final com.sun.management.ThreadMXBean threadBean =
                        (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
                try (SqlExecutionContextImpl context = new UncheckedLiveViewCompileContext()) {
                    context.setQueryEngine(QueryEngine.BATCH);
                    // Warm up applied-input cursor path, output buffers (200-row batch), ThreadMXBean, and JIT past C2/LambdaForm thresholds.
                    for (int pass = 0; pass < 30; pass++) {
                        foldFusedBatchRange(plan, wf, anchorWindow, context, 31_000L, 230_000L, 200);
                    }
                    threadBean.getCurrentThreadAllocatedBytes();

                    // Measure steady-state fused fold across 200 rows (231..430): must allocate 0 heap bytes.
                    try (RecordCursor base = wf.openAppliedInput(plan, anchorWindow, context, 231_000L, 430_000L);
                         RecordCursor window = wf.getIncrementalCursor(base, context)) {
                        final RecordCursor out = plan.wrapWindowOutput(window, context);
                        final long heapBefore = threadBean.getCurrentThreadAllocatedBytes();
                        long rows = 0;
                        while (out.hasNext()) {
                            rows++;
                        }
                        final long heapBytes = threadBean.getCurrentThreadAllocatedBytes() - heapBefore;
                        Assert.assertEquals(200L, rows);
                        Assert.assertEquals("unexpected heap allocation in steady-state fused batch fold", 0L, heapBytes);
                    }
                }
            }
        });
    }

    @Test
    public void testFusedWindowStateMidFlightDeclineAndReAdoptOnBatch() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 100);
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_MAP_FUSION_ENABLED, "true");
        assertMemoryLeak(() -> {
            selectEngine(QueryEngine.BATCH);
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL CAPACITY 32, v DOUBLE, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('2026-01-01T00:01:00.000000Z', 'a', 4.0, 10),
                    ('2026-01-01T00:02:00.000000Z', 'b', 8.0, 20),
                    ('2026-01-01T00:03:00.000000Z', 'a', NULL, 5)
                    """);
            drainWalQueue();

            final String viewSelect = """
                    SELECT ts, sym, v, x,
                        min(v) OVER w AS min_v,
                        max(v) OVER w AS max_v,
                        sum(x) OVER w AS sum_x,
                        count(v) OVER w AS cnt_v,
                        avg(v) OVER w AS avg_v
                    FROM base
                    WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')
                    """;
            final String oracleSql = """
                    SELECT ts, sym, v, x,
                        min(v) OVER w AS min_v,
                        max(v) OVER w AS max_v,
                        sum(x) OVER w AS sum_x,
                        count(v) OVER w AS cnt_v,
                        avg(v) OVER w AS avg_v
                    FROM (SELECT ts, sym, v, x, timestamp_floor('1d', ts) AS bucket FROM base)
                    WINDOW w AS (PARTITION BY sym, bucket ORDER BY ts)
                    """;

            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSelect);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertTrue(instance.getCompiledPlan().isBatch());
                final LiveViewWindow window = instance.getAnchorWindow();
                Assert.assertNotNull(window);
                final LiveViewWindowStatePlan statePlan = window.getCheckpointWindowStatePlan();
                Assert.assertNotNull(statePlan);
                assertAllFunctionsFusedIntoAnchorMap(instance);

                // Decline fusion mid-stream: lowers fused state back into private kernel maps.
                Assert.assertFalse(window.bindCheckpointWindowStatePlan(null));
                Assert.assertFalse(window.isWindowStateFused());
                execute("""
                        INSERT INTO base VALUES
                        ('2026-01-01T00:04:00.000000Z', 'a', 12.0, 15),
                        ('2026-01-01T00:05:00.000000Z', 'b', 2.0, -4),
                        ('2026-01-01T00:06:00.000000Z', 'c', 9.0, 1)
                        """);
                drainWalQueue();
                driveRefreshToQuiescence(job);
                assertOracleEqualsView(oracleSql, "lv");

                // Re-adopt fusion mid-stream: hoists private kernel maps back into the single anchor map.
                Assert.assertTrue(window.bindCheckpointWindowStatePlan(statePlan));
                assertAllFunctionsFusedIntoAnchorMap(instance);
                execute("""
                        INSERT INTO base VALUES
                        ('2026-01-01T00:07:00.000000Z', 'a', 1.0, 3),
                        ('2026-01-01T00:08:00.000000Z', 'c', 15.0, 7),
                        ('2026-01-02T00:01:00.000000Z', 'a', 6.0, 2)
                        """);
                drainWalQueue();
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
                assertOracleEqualsView(oracleSql, "lv");
            }
        });
    }

    @Test
    public void testLateRowInAnchoredLiveViewUsesKeyedReplayOnBatch() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_KEYED_SCAN_INDEX_OPEN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_SPARSE_PUBLICATION_ENABLED, "true");
        assertMemoryLeak(() -> {
            selectEngine(QueryEngine.BATCH);
            execute("CREATE TABLE ticks (ts TIMESTAMP, sym SYMBOL CAPACITY 256 INDEX, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");

            // Day 1: small closed day so day 2 starts cleanly past day 1.
            execute("""
                    INSERT INTO ticks VALUES
                    ('2026-01-01T12:00:00.000000Z', 'sym_0', 1.0),
                    ('2026-01-01T12:01:00.000000Z', 'sym_1', 2.0)
                    """);
            // Day 2 part 1: 10,000 rows across 200 distinct symbols (50 rows/key), seals a mid-day root.
            execute("""
                    INSERT INTO ticks
                    SELECT ('2026-01-02T00:01:00.000000Z'::TIMESTAMP + (x - 1) * 1_000_000),
                           'sym_' || ((x - 1) % 200),
                           (x % 50)::DOUBLE + 1.0
                    FROM long_sequence(10_000)
                    """);
            drainWalQueue();

            final String viewSelect = """
                    SELECT ts, sym, v,
                        sum(v) OVER w AS sum_v,
                        count(v) OVER w AS cnt_v,
                        min(v) OVER w AS min_v,
                        max(v) OVER w AS max_v
                    FROM ticks
                    WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')
                    """;
            final String oracleSql = """
                    SELECT ts, sym, v,
                        sum(v) OVER w AS sum_v,
                        count(v) OVER w AS cnt_v,
                        min(v) OVER w AS min_v,
                        max(v) OVER w AS max_v
                    FROM (SELECT ts, sym, v, timestamp_floor('1d', ts) AS bucket FROM ticks)
                    WINDOW w AS (PARTITION BY sym, bucket ORDER BY ts)
                    """;

            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSelect);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);

                // Day 2 part 2: 10,000 more rows above the mid-day root (total 20,000 rows in Day 2, 100 rows/key).
                execute("""
                        INSERT INTO ticks
                        SELECT ('2026-01-02T00:01:00.000000Z'::TIMESTAMP + (x + 10_000) * 1_000_000),
                               'sym_' || ((x - 1) % 200),
                               (x % 30)::DOUBLE + 2.0
                        FROM long_sequence(10_000)
                        """);
                drainWalQueue();
                driveRefreshToQuiescence(job);

                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertTrue("expected batch plan", instance.getCompiledPlan().isBatch());
                assertAllFunctionsFusedIntoAnchorMap(instance);

                // 1. Late row for sym_7 above the mid-day root -> open-segment keyed resume (~51 rows, NOT 10,000+).
                final long scanBeforeResume = instance.getO3ReplayScanRows();
                execute("INSERT INTO ticks VALUES ('2026-01-02T03:30:00.000000Z', 'sym_7', 99.5)");
                drainWalQueue();
                driveRefreshToQuiescence(job);

                final long resumeScannedRows = instance.getO3ReplayScanRows() - scanBeforeResume;
                Assert.assertEquals(1L, job.getStatsForTest().get(OPEN_SEGMENT_KEYED_RESUME_COUNT));
                Assert.assertTrue(
                        "keyed open-segment resume must scan O(key rows), not the full open day; scanned=" + resumeScannedRows,
                        resumeScannedRows > 0 && resumeScannedRows <= 150
                );
                assertNoRefreshFaults("lv");
                assertOracleEqualsView(oracleSql, "lv");

                // 2. Late row for sym_13 before the first Day 2 root -> cold keyed open-segment replay (~101 rows, NOT 20,000+).
                final long scanBeforeCold = instance.getO3ReplayScanRows();
                execute("INSERT INTO ticks VALUES ('2026-01-02T00:00:30.000000Z', 'sym_13', 77.25)");
                drainWalQueue();
                driveRefreshToQuiescence(job);

                final long coldScannedRows = instance.getO3ReplayScanRows() - scanBeforeCold;
                Assert.assertEquals(1L, job.getStatsForTest().get(OPEN_SEGMENT_COLD_KEYED_REPLAY_COUNT));
                Assert.assertTrue(
                        "cold keyed open-segment replay must scan O(key rows), not the full open day; scanned=" + coldScannedRows,
                        coldScannedRows > 0 && coldScannedRows <= 150
                );
                assertQuery("SELECT o3_open_segment_keyed_resume_count, o3_open_segment_cold_keyed_replay_count FROM live_views() WHERE view_name = 'lv'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                o3_open_segment_keyed_resume_count\to3_open_segment_cold_keyed_replay_count
                                1\t1
                                """);
                assertNoRefreshFaults("lv");
                assertOracleEqualsView(oracleSql, "lv");

                // 3. Forward rows on both repaired and untouched keys continue cleanly.
                execute("""
                        INSERT INTO ticks VALUES
                        ('2026-01-02T10:00:00.000000Z', 'sym_7', 1.5),
                        ('2026-01-02T10:00:01.000000Z', 'sym_13', 2.5),
                        ('2026-01-02T10:00:02.000000Z', 'sym_42', 3.5)
                        """);
                drainWalQueue();
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
                assertOracleEqualsView(oracleSql, "lv");
            }

            // Restart restores from timeline and stays exact.
            restartLiveViews();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                final LiveViewInstance restarted = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(restarted);
                assertRestoredFromTimeline("lv", restarted);
                assertOracleEqualsView(oracleSql, "lv");
            }
        });
    }

    @Test
    public void testLateRowInFilteredAnchoredLiveViewUsesKeyedReplayOnBatch() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_KEYED_SCAN_INDEX_OPEN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_SPARSE_PUBLICATION_ENABLED, "true");
        assertMemoryLeak(() -> {
            selectEngine(QueryEngine.BATCH);
            execute("CREATE TABLE ticks (ts TIMESTAMP, sym SYMBOL CAPACITY 128 INDEX, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // Closed Day 1: 6,000 rows across 100 symbols (60 rows/key, half with v > 0, half with v <= 0).
            execute("""
                    INSERT INTO ticks
                    SELECT ('2026-01-01T00:01:00.000000Z'::TIMESTAMP + (x - 1) * 1_000_000),
                           'sym_' || ((x - 1) % 100),
                           CASE WHEN x % 2 = 0 THEN (x % 25)::DOUBLE + 1.0 ELSE -1.0 END
                    FROM long_sequence(6_000)
                    """);
            // Open Day 2: closes Day 1 so late rows in Day 1 take closed-segment keyed replay through the filter.
            execute("""
                    INSERT INTO ticks VALUES
                    ('2026-01-02T00:01:00.000000Z', 'sym_0', 10.0),
                    ('2026-01-02T00:02:00.000000Z', 'sym_1', 20.0)
                    """);
            drainWalQueue();

            final String viewSelect = """
                    SELECT ts, sym, v,
                        sum(v) OVER w AS sum_v,
                        count(v) OVER w AS cnt_v
                    FROM ticks
                    WHERE v > 0.0
                    WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')
                    """;
            final String oracleSql = """
                    SELECT ts, sym, v,
                        sum(v) OVER w AS sum_v,
                        count(v) OVER w AS cnt_v
                    FROM (SELECT ts, sym, v, timestamp_floor('1d', ts) AS bucket FROM ticks WHERE v > 0.0)
                    WINDOW w AS (PARTITION BY sym, bucket ORDER BY ts)
                    """;

            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSelect);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertTrue(instance.getCompiledPlan().isBatch());

                final long scanBefore = instance.getO3ReplayScanRows();
                execute("""
                        INSERT INTO ticks VALUES
                        ('2026-01-01T00:00:30.000000Z', 'sym_5', 50.0),
                        ('2026-01-01T00:00:31.000000Z', 'sym_5', -10.0)
                        """);
                drainWalQueue();
                driveRefreshToQuiescence(job);

                final long scannedRows = instance.getO3ReplayScanRows() - scanBefore;
                Assert.assertEquals(1L, job.getStatsForTest().get(KEYED_REPLAY_SEGMENT_COUNT));
                Assert.assertTrue(
                        "filtered closed-segment keyed replay must scan O(key rows), not full day; scanned=" + scannedRows,
                        scannedRows > 0 && scannedRows <= 150
                );
                assertNoRefreshFaults("lv");
                assertOracleEqualsView(oracleSql, "lv");
            }
        });
    }

    @Test
    public void testSelectCompileErrorStopsWithoutBurningRetryBudgetOrDurableInvalidation() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX, 3);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE lookup (k SYMBOL)");
            execute("INSERT INTO lookup VALUES ('a'), ('b')");
            execute("""
                    INSERT INTO base VALUES
                    ('2026-01-01T00:01:00.000000Z', 'a', 10),
                    ('2026-01-01T00:02:00.000000Z', 'c', 20),
                    ('2026-01-01T00:03:00.000000Z', 'b', 30)
                    """);
            drainWalQueue();

            final String viewSelect = "SELECT ts, g, x, sum(x) OVER w s "
                    + "FROM base WHERE g IN (SELECT k FROM lookup) "
                    + "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR DAILY '00:00')";
            final String oracleSql = "SELECT ts, g, x, sum(x) OVER (PARTITION BY g, bucket ORDER BY ts) s "
                    + "FROM (SELECT ts, g, x, timestamp_floor('1d', ts) AS bucket FROM base WHERE g IN (SELECT k FROM lookup))";
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSelect);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
                assertOracleEqualsView(oracleSql, "lv");
            }

            // Drop the lookup table so stored SELECT recompilation fails after restart.
            execute("DROP TABLE lookup");
            drainWalQueue();
            restartLiveViews();

            // Drive well past flush retry budget (3) to verify compile errors stop cleanly without burning retries or invalidating _lv.s.
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                for (int i = 0; i < 20; i++) {
                    setCurrentMicros(currentMicros + 10_000_000L);
                    drainWalQueue();
                    job.run();
                    drainWalQueue();
                }

                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertTrue("compile error must block refresh in memory", instance.isCheckpointRecoveryBlocked());
                Assert.assertTrue("compile error must enter COMPILE_BLOCKED phase", instance.isSelectCompileBlocked());
                Assert.assertEquals(LiveViewCheckpointRecoveryPhase.COMPILE_BLOCKED, instance.getCheckpointRecoveryPhase());
                Assert.assertFalse("compile error must not durably invalidate _lv.s", instance.isInvalid());
                Assert.assertEquals("compile error must not burn flush retry budget", 0, instance.getFlushRetryCount());

                final StringSink statusSink = new StringSink();
                printSql("SELECT view_status, checkpoint_recovery_phase, invalidation_reason FROM live_views() WHERE view_name = 'lv'", statusSink);
                final String statusText = statusSink.toString();
                Assert.assertTrue("expected view_status=invalid and compile_blocked in live_views(): " + statusText,
                        statusText.contains("invalid\tcompile_blocked\t"));
                Assert.assertFalse("must not overload rebuild_blocked phase: " + statusText,
                        statusText.contains("rebuild_blocked"));
                Assert.assertTrue("expected real compile error in invalidation_reason: " + statusText,
                        statusText.contains("table does not exist"));
                Assert.assertFalse("must not report misleading flush retry budget exhausted: " + statusText,
                        statusText.contains("flush retry budget exhausted"));

                // Existing materialized rows remain queryable while blocked.
                final StringSink countSink = new StringSink();
                printSql("SELECT count() FROM lv", countSink);
                TestUtils.assertEquals("count\n2\n", countSink);

                // Restoring the missing dependency resumes refresh IN-PROCESS (no restart needed) once the probe interval passes.
                execute("CREATE TABLE lookup (k SYMBOL)");
                execute("INSERT INTO lookup VALUES ('a'), ('b')");
                execute("INSERT INTO base VALUES ('2026-01-01T00:04:00.000000Z', 'a', 40)");
                drainWalQueue();
                setCurrentMicros(currentMicros + 6_000_000L);
                driveRefreshToQuiescence(job);

                Assert.assertFalse("in-process probe must clear COMPILE_BLOCKED", instance.isSelectCompileBlocked());
                Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
                Assert.assertEquals(LiveViewCheckpointRecoveryPhase.NONE, instance.getCheckpointRecoveryPhase());
                Assert.assertFalse(instance.isInvalid());
                Assert.assertEquals(0, instance.getFlushRetryCount());
                assertQuery("SELECT view_status, checkpoint_recovery_phase FROM live_views() WHERE view_name = 'lv'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                view_status\tcheckpoint_recovery_phase
                                active\t
                                """);
                assertOracleEqualsView(oracleSql, "lv");
            }
        });
    }

    @Test
    public void testMidDrainRecoveryCompileErrorPausesInCompileBlockedAndRecoversInProcess() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 2);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX, 3);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE lookup (k SYMBOL)");
            execute("INSERT INTO lookup VALUES ('a'), ('b')");
            execute("""
                    INSERT INTO base VALUES
                    ('2026-01-01T00:01:00.000000Z', 'a', 10),
                    ('2026-01-01T00:02:00.000000Z', 'b', 20),
                    ('2026-01-01T00:03:00.000000Z', 'a', 30)
                    """);
            drainWalQueue();

            final String viewSelect = "SELECT ts, g, x, sum(x) OVER w s "
                    + "FROM base WHERE g IN (SELECT k FROM lookup) "
                    + "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR DAILY '00:00')";
            final String oracleSql = "SELECT ts, g, x, sum(x) OVER (PARTITION BY g, bucket ORDER BY ts) s "
                    + "FROM (SELECT ts, g, x, timestamp_floor('1d', ts) AS bucket FROM base WHERE g IN (SELECT k FROM lookup))";
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSelect);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                execute("""
                        INSERT INTO base VALUES
                        ('2026-01-01T00:04:00.000000Z', 'a', 40),
                        ('2026-01-01T00:05:00.000000Z', 'b', 50)
                        """);
                drainWalQueue();
                driveRefreshToQuiescence(job);
                assertOracleEqualsView(oracleSql, "lv");
            }

            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);

            // Trigger a mid-drain fault during predecessor resume after windowStateDirty is set,
            // drop the lookup table, and clear the cached factory right before mid-drain recovery runs
            // so recoverWindowStateAfterMidDrainFailure hits SelectCompileException.
            final AtomicBoolean faultInjected = new AtomicBoolean(false);
            final AtomicBoolean lookupDropped = new AtomicBoolean(false);
            final LiveViewRefreshHooks hooks = new LiveViewRefreshHooks() {
                @Override
                public void beforeResumeReplay() {
                    if (faultInjected.compareAndSet(false, true)) {
                        try {
                            execute("DROP TABLE lookup");
                            lookupDropped.set(true);
                        } catch (SqlException e) {
                            throw new RuntimeException(e);
                        }
                        throw CairoException.nonCritical().put("injected mid-drain resume fault");
                    }
                }

                @Override
                public void onRefreshFault(Throwable t) {
                    if (lookupDropped.get() && instance.getCompiledFactory() != null) {
                        instance.prepareForRecompile();
                    }
                }
            };

            execute("INSERT INTO base VALUES ('2026-01-01T00:04:30.000000Z', 'a', 5)");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                job.setHooksForTest(hooks);
                for (int i = 0; i < 10; i++) {
                    setCurrentMicros(currentMicros + 1_000_000L);
                    job.run();
                }
            }

            Assert.assertTrue("hook must have injected the mid-drain fault", faultInjected.get());
            Assert.assertTrue("mid-drain recovery compile error must pause in COMPILE_BLOCKED", instance.isSelectCompileBlocked());
            Assert.assertEquals(LiveViewCheckpointRecoveryPhase.COMPILE_BLOCKED, instance.getCheckpointRecoveryPhase());
            Assert.assertFalse("mid-drain recovery compile error must not invalidate _lv.s", instance.isInvalid());
            Assert.assertEquals("mid-drain recovery compile error must not burn flush retry budget", 0, instance.getFlushRetryCount());

            // Recreate the lookup table and let in-process probing recover without restart.
            execute("CREATE TABLE lookup (k SYMBOL)");
            execute("INSERT INTO lookup VALUES ('a'), ('b')");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                setCurrentMicros(currentMicros + 6_000_000L);
                driveRefreshToQuiescence(job);
                Assert.assertFalse(instance.isSelectCompileBlocked());
                Assert.assertFalse(instance.isInvalid());
                Assert.assertEquals(0, instance.getFlushRetryCount());
                assertOracleEqualsView(oracleSql, "lv");
            }
        });
    }

    @Test
    public void testKeyedClosedSegmentReplayWithMultipleInternalBoundariesNonSparseOnBatch() throws Exception {
        assertKeyedClosedSegmentMultipleInternalBoundariesOnBatch(false);
    }

    @Test
    public void testKeyedClosedSegmentReplayWithMultipleInternalBoundariesSparseOnBatch() throws Exception {
        assertKeyedClosedSegmentMultipleInternalBoundariesOnBatch(true);
    }

    @Test
    public void testIndexScanForwardKeysAndFrameScanValidation() throws Exception {
        assertMemoryLeak(() -> {
            selectEngine(QueryEngine.BATCH);
            execute("CREATE TABLE sym_tbl (ts TIMESTAMP, sym SYMBOL CAPACITY 32 INDEX, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO sym_tbl VALUES
                    ('2026-01-01T00:00:01.000000Z', 'a', 1),
                    ('2026-01-01T00:00:02.000000Z', NULL, 2),
                    ('2026-01-01T00:00:03.000000Z', 'b', 3),
                    ('2026-01-01T00:00:04.000000Z', 'a', 4),
                    ('2026-01-01T00:00:05.000000Z', NULL, 5),
                    ('2026-01-01T00:00:06.000000Z', 'c', 6)
                    """);
            drainWalQueue();

            // Invalid negative (including -1 which must not alias VALUE_IS_NULL) and overflow symbol keys are rejected.
            final IntList invalidKeys = new IntList();
            invalidKeys.add(-1);
            invalidKeys.add(SymbolTable.VALUE_NOT_FOUND);
            invalidKeys.add(-100);
            invalidKeys.add(Integer.MIN_VALUE + 1);
            invalidKeys.add(Integer.MAX_VALUE);
            for (int i = 0; i < invalidKeys.size(); i++) {
                final IntList bad = new IntList(1);
                bad.add(invalidKeys.getQuick(i));
                final CairoException ex = Assert.assertThrows(
                        "key=" + invalidKeys.getQuick(i),
                        CairoException.class,
                        () -> IndexScan.forwardKeys(1, bad)
                );
                Assert.assertFalse(ex.isCritical());
                TestUtils.assertContains(ex.getFlyweightMessage(), "invalid symbol key");
            }

            final String viewSql = "SELECT ts, sym, v, sum(v) OVER (PARTITION BY sym ORDER BY ts) s FROM sym_tbl";
            try (SqlExecutionContextImpl context = new UncheckedLiveViewCompileContext()) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = engine.select(viewSql, context)) {
                    final LiveViewCompiledPlan plan = LiveViewCompiledPlan.of(factory, 0);
                    Assert.assertTrue(plan.isBatch());
                    final BatchLiveViewWindowFactory wf = (BatchLiveViewWindowFactory) plan.getWindowFactory();
                    final PageFrameRecordCursorFactory pff = plan.getPageFrameFactory();

                    // 1. Empty key list yields 0 rows cleanly.
                    final IntList emptyKeys = new IntList(0);
                    final LongList emptyValues = scanIndexedValues(wf, pff, 1, emptyKeys, context);
                    Assert.assertEquals(0, emptyValues.size());

                    // 2. NULL symbol key (SymbolTable.VALUE_IS_NULL) returns only NULL-symbol rows (v = 2, 5).
                    final IntList nullKey = new IntList(1);
                    nullKey.add(SymbolTable.VALUE_IS_NULL);
                    final LongList nullValues = scanIndexedValues(wf, pff, 1, nullKey, context);
                    Assert.assertEquals(2, nullValues.size());
                    Assert.assertEquals(2L, nullValues.getQuick(0));
                    Assert.assertEquals(5L, nullValues.getQuick(1));

                    // 3. Duplicate keys are deduplicated and returned in forward timestamp order.
                    final IntList dupKeys = new IntList(5);
                    dupKeys.add(0); // 'a'
                    dupKeys.add(SymbolTable.VALUE_IS_NULL);
                    dupKeys.add(0); // duplicate 'a'
                    dupKeys.add(1); // 'b'
                    dupKeys.add(SymbolTable.VALUE_IS_NULL); // duplicate NULL
                    final LongList dupValues = scanIndexedValues(wf, pff, 1, dupKeys, context);
                    Assert.assertEquals(5, dupValues.size());
                    Assert.assertEquals(1L, dupValues.getQuick(0));
                    Assert.assertEquals(2L, dupValues.getQuick(1));
                    Assert.assertEquals(3L, dupValues.getQuick(2));
                    Assert.assertEquals(4L, dupValues.getQuick(3));
                    Assert.assertEquals(5L, dupValues.getQuick(4));
                }

                // 4. Dropped index on symbol column is rejected with non-critical CairoException before cursor open.
                execute("ALTER TABLE sym_tbl ALTER COLUMN sym DROP INDEX");
                drainWalQueue();
                try (RecordCursorFactory factory = engine.select(viewSql, context)) {
                    final LiveViewCompiledPlan plan = LiveViewCompiledPlan.of(factory, 0);
                    final BatchLiveViewWindowFactory wf = (BatchLiveViewWindowFactory) plan.getWindowFactory();
                    final PageFrameRecordCursorFactory pff = plan.getPageFrameFactory();
                    final IntList oneKey = new IntList(1);
                    oneKey.add(0);
                    final CairoException ex = Assert.assertThrows(CairoException.class, () -> {
                        try (LiveViewFrameScan scan = new LiveViewFrameScan()) {
                            scan.ofAppliedRangeIndexed(
                                    wf.getInputProjection(),
                                    pff,
                                    Long.MIN_VALUE + 1,
                                    Long.MAX_VALUE,
                                    1,
                                    oneKey,
                                    Long.MAX_VALUE,
                                    context
                            );
                        }
                    });
                    Assert.assertFalse(ex.isCritical());
                    TestUtils.assertContains(ex.getFlyweightMessage(), "indexed forward timestamp range cursor requires an indexed symbol column");
                }
            }
        });
    }

    @Test
    public void testWhereUncorrelatedScalarSubqueryLiveViewsOnBothEngines() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE bounds (lo LONG, lo_s STRING, hi_s STRING)");
            execute("INSERT INTO bounds VALUES (10, '2026-01-01T00:02:00.000000Z', '2026-01-01T00:07:00.000000Z')");
            execute("""
                    INSERT INTO base VALUES
                    ('2026-01-01T00:01:00.000000Z', 'a', 5),
                    ('2026-01-01T00:02:00.000000Z', 'a', 11),
                    ('2026-01-01T00:03:00.000000Z', 'a', 12),
                    ('2026-01-01T00:04:00.000000Z', 'b', 25),
                    ('2026-01-01T00:05:00.000000Z', 'b', 35)
                    """);
            drainWalQueue();

            // Direct scalar comparison AND expression-target BETWEEN with STRING scalar subquery bounds:
            // without the live-view guard in JoinBinder.isJoinedUncorrelatedScalar(), BATCH rewrites
            // dateadd('s', 0, ts) BETWEEN (SELECT min(lo_s)...) AND (SELECT max(hi_s)...) into a CROSS JOIN JoinPlan!
            final String exprSelect = "SELECT ts, g, x, sum(x) OVER w s "
                    + "FROM base WHERE x > (SELECT min(lo) FROM bounds) "
                    + "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR DAILY '00:00')";
            final String exprOracle = "SELECT ts, g, x, sum(x) OVER (PARTITION BY g, bucket ORDER BY ts) s "
                    + "FROM (SELECT ts, g, x, timestamp_floor('1d', ts) AS bucket FROM base WHERE x > (SELECT min(lo) FROM bounds))";
            final String betweenSelect = "SELECT ts, g, x, sum(x) OVER w s "
                    + "FROM base WHERE dateadd('s', 0, ts) BETWEEN (SELECT min(lo_s) FROM bounds) AND (SELECT max(hi_s) FROM bounds) "
                    + "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR DAILY '00:00')";
            final String betweenOracle = "SELECT ts, g, x, sum(x) OVER (PARTITION BY g, bucket ORDER BY ts) s "
                    + "FROM (SELECT ts, g, x, timestamp_floor('1d', ts) AS bucket FROM base "
                    + "WHERE dateadd('s', 0, ts) BETWEEN (SELECT min(lo_s) FROM bounds) AND (SELECT max(hi_s) FROM bounds))";

            final ObjList<QueryEngine> engines = new ObjList<>(2);
            engines.add(QueryEngine.LEGACY);
            engines.add(QueryEngine.BATCH);
            for (int e = 0; e < engines.size(); e++) {
                final QueryEngine qe = engines.getQuick(e);
                selectEngine(qe);
                final String suffix = qe == QueryEngine.BATCH ? "_batch" : "_legacy";
                execute("CREATE LIVE VIEW lv_expr" + suffix + " FLUSH EVERY 100ms START FROM BEGINNING AS " + exprSelect);
                execute("CREATE LIVE VIEW lv_between" + suffix + " FLUSH EVERY 100ms START FROM BEGINNING AS " + betweenSelect);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv_expr" + suffix);
                    assertNoRefreshFaults("lv_between" + suffix);
                    assertOracleEqualsView(exprOracle, "lv_expr" + suffix);
                    assertOracleEqualsView(betweenOracle, "lv_between" + suffix);
                }
            }

            // Upgrade views created on LEGACY to BATCH and refresh incrementally.
            selectEngine(QueryEngine.BATCH);
            restartLiveViews();
            execute("""
                    INSERT INTO base VALUES
                    ('2026-01-01T00:06:00.000000Z', 'a', 20),
                    ('2026-01-01T00:07:00.000000Z', 'b', 9),
                    ('2026-01-01T00:08:00.000000Z', 'b', 30)
                    """);
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                final LiveViewInstance exprUpgraded = engine.getLiveViewRegistry().getViewInstance("lv_expr_legacy");
                final LiveViewInstance betweenUpgraded = engine.getLiveViewRegistry().getViewInstance("lv_between_legacy");
                Assert.assertNotNull(exprUpgraded);
                Assert.assertNotNull(betweenUpgraded);
                Assert.assertTrue(exprUpgraded.getCompiledPlan().isBatch());
                Assert.assertTrue(betweenUpgraded.getCompiledPlan().isBatch());
                Assert.assertFalse(exprUpgraded.isCheckpointRecoveryBlocked());
                Assert.assertFalse(betweenUpgraded.isCheckpointRecoveryBlocked());
                assertNoRefreshFaults("lv_expr_legacy");
                assertNoRefreshFaults("lv_between_legacy");
                assertOracleEqualsView(exprOracle, "lv_expr_legacy");
                assertOracleEqualsView(betweenOracle, "lv_between_legacy");
            }
        });
    }

    @Test
    public void testFusedToTopKeepsPrivateKernelArenaClosedAndDeclineFailureReleasesCleanly() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 100);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 67_108_864);
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_MAP_FUSION_ENABLED, "true");
        assertMemoryLeak(() -> {
            selectEngine(QueryEngine.BATCH);
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL CAPACITY 32, v DOUBLE, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('2026-01-01T00:01:00.000000Z', 'a', 4.0, 10),
                    ('2026-01-01T00:02:00.000000Z', 'b', 8.0, 20),
                    ('2026-01-01T00:03:00.000000Z', 'c', 12.0, 30)
                    """);
            drainWalQueue();

            final String viewSelect = """
                    SELECT ts, sym, v, x,
                        min(v) OVER w AS min_v,
                        max(v) OVER w AS max_v,
                        sum(x) OVER w AS sum_x,
                        count(v) OVER w AS cnt_v,
                        avg(v) OVER w AS avg_v
                    FROM base
                    WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')
                    """;
            final String oracleSql = """
                    SELECT ts, sym, v, x,
                        min(v) OVER w AS min_v,
                        max(v) OVER w AS max_v,
                        sum(x) OVER w AS sum_x,
                        count(v) OVER w AS cnt_v,
                        avg(v) OVER w AS avg_v
                    FROM (SELECT ts, sym, v, x, timestamp_floor('1d', ts) AS bucket FROM base)
                    WINDOW w AS (PARTITION BY sym, bucket ORDER BY ts)
                    """;

            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSelect);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertTrue(instance.getCompiledPlan().isBatch());
                final LiveViewWindow window = instance.getAnchorWindow();
                Assert.assertNotNull(window);
                assertAllFunctionsFusedIntoAnchorMap(instance);

                final MemoryTracker tracker = instance.getMemoryTracker();
                Assert.assertNotNull("expected per-view memory tracker", tracker);
                final long usedBeforeToTop = tracker.getUsed();

                // M1: Calling toTop() on fused LiveViewKernelCall must not reopen private states arena or maps.
                final ObjList<WindowFunction> functions = instance.getCompiledPlan().getWindowFactory().getWindowFunctions();
                for (int i = 0, n = functions.size(); i < n; i++) {
                    functions.getQuick(i).toTop();
                }
                Assert.assertEquals("toTop() on fused calls must not reopen private native arenas", usedBeforeToTop, tracker.getUsed());
                assertAllFunctionsFusedIntoAnchorMap(instance);

                // M2: Squeeze the memory limit so declineWindowStatePlan() fails partway through reopening/lowering.
                // Must leave fusion active, release every reopened private map/arena, and leak zero bytes.
                final long savedLimit = tracker.getLimit();
                boolean hasDeclineThrown = false;
                // Allow enough headroom for narrow anchorMap so reopenProjectionMaps() fails after opening at least one private map,
                // or fails during lowerProjectionInto().
                for (long extra = 0; extra <= 512 * 1024; extra = extra == 0 ? 1024 : extra * 2) {
                    Unsafe.putLongVolatile(tracker.nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, usedBeforeToTop + extra);
                    try {
                        window.bindCheckpointWindowStatePlan(null);
                        // If limit was large enough to succeed, re-adopt and stop probing.
                        Assert.fail("expected OOM before reaching headroom " + extra);
                    } catch (CairoException e) {
                        Assert.assertTrue("expected OOM, got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        hasDeclineThrown = true;
                        Assert.assertTrue("failed decline must keep fusion active", window.isWindowStateFused());
                        assertAllFunctionsFusedIntoAnchorMap(instance);
                        Assert.assertEquals(
                                "failed decline must release narrow map and every reopened private kernel map/arena",
                                usedBeforeToTop,
                                tracker.getUsed()
                        );
                        if (extra >= 64 * 1024) {
                            break;
                        }
                    } finally {
                        Unsafe.putLongVolatile(tracker.nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, savedLimit);
                    }
                }
                Assert.assertTrue("expected declineWindowStatePlan to hit memory limit", hasDeclineThrown);

                // Refresh continues cleanly after failed decline.
                execute("INSERT INTO base VALUES ('2026-01-01T00:04:00.000000Z', 'a', 10.0, 5)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
                assertOracleEqualsView(oracleSql, "lv");
            }
        });
    }

    @Test
    public void testMixedFusedAndUnfusedCallsCheckpointRoundTrip() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 3);
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_MAP_FUSION_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL CAPACITY 32, v DOUBLE, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('2026-01-01T00:01:00.000000Z', 'a', 10.0, 100),
                    ('2026-01-01T00:02:00.000000Z', 'b', 5.0, 200),
                    ('2026-01-01T00:03:00.000000Z', 'a', 25.0, 300),
                    ('2026-01-01T00:04:00.000000Z', 'a', 15.0, 400),
                    ('2026-01-01T00:05:00.000000Z', 'b', 30.0, 500)
                    """);
            drainWalQueue();

            final String viewSelect = """
                    SELECT ts, sym, v, x,
                        sum(x) OVER w AS sum_x,
                        min(v) OVER w AS min_v,
                        max(v) OVER w AS max_v,
                        count(*) OVER w AS cnt_all,
                        lag(x, 2, -1) OVER w AS lag_x,
                        max(v) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS roll_max
                    FROM base
                    WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')
                    """;
            final String oracleSql = """
                    SELECT ts, sym, v, x,
                        sum(x) OVER (PARTITION BY sym, bucket ORDER BY ts) AS sum_x,
                        min(v) OVER (PARTITION BY sym, bucket ORDER BY ts) AS min_v,
                        max(v) OVER (PARTITION BY sym, bucket ORDER BY ts) AS max_v,
                        count(*) OVER (PARTITION BY sym, bucket ORDER BY ts) AS cnt_all,
                        lag(x, 2, -1) OVER (PARTITION BY sym, bucket ORDER BY ts) AS lag_x,
                        max(v) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS roll_max
                    FROM (SELECT ts, sym, v, x, timestamp_floor('1d', ts) AS bucket FROM base)
                    """;

            // Seed on LEGACY
            selectEngine(QueryEngine.LEGACY);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSelect);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                assertOracleEqualsView(oracleSql, "lv");
            }

            // Restart on BATCH -> restores mixed fused + unfused roots without rebuild
            selectEngine(QueryEngine.BATCH);
            restartLiveViews();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                final LiveViewInstance batchInstance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(batchInstance);
                Assert.assertTrue(batchInstance.getCompiledPlan().isBatch());
                assertRestoredFromTimeline("lv", batchInstance);
                Assert.assertTrue(batchInstance.getAnchorWindow().isWindowStateFused());
                int fusedCount = 0;
                int unfusedCount = 0;
                final ObjList<WindowFunction> functions = batchInstance.getCompiledPlan().getWindowFactory().getWindowFunctions();
                for (int i = 0, n = functions.size(); i < n; i++) {
                    if (functions.getQuick(i).isWindowStateOwned()) {
                        fusedCount++;
                    } else {
                        unfusedCount++;
                    }
                }
                Assert.assertEquals(4, fusedCount);
                Assert.assertEquals(2, unfusedCount);

                execute("""
                        INSERT INTO base VALUES
                        ('2026-01-01T00:06:00.000000Z', 'a', 7.0, 600),
                        ('2026-01-01T00:07:00.000000Z', 'b', 40.0, 700),
                        ('2026-01-02T00:01:00.000000Z', 'a', 3.0, 800)
                        """);
                drainWalQueue();
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
                assertOracleEqualsView(oracleSql, "lv");
            }

            // Restart back on LEGACY -> restores BATCH mixed roots without rebuild
            selectEngine(QueryEngine.LEGACY);
            restartLiveViews();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                final LiveViewInstance legacyAgain = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(legacyAgain);
                Assert.assertFalse(legacyAgain.getCompiledPlan().isBatch());
                assertRestoredFromTimeline("lv", legacyAgain);
                execute("INSERT INTO base VALUES ('2026-01-02T00:02:00.000000Z', 'a', 11.0, 900)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
                assertOracleEqualsView(oracleSql, "lv");
            }
        });
    }

    @Test
    public void testFusedAnchoredWindowExtendedColumnTypes() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 3);
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_MAP_FUSION_ENABLED, "true");
        assertMemoryLeak(() -> {
            selectEngine(QueryEngine.BATCH);
            execute("""
                    CREATE TABLE ext_base (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 32,
                        vc VARCHAR,
                        d DATE,
                        t2 TIMESTAMP,
                        dbl DOUBLE,
                        dec8 DECIMAL(2, 1),
                        dec16 DECIMAL(4, 2),
                        dec32 DECIMAL(9, 2),
                        dec64 DECIMAL(18, 4),
                        dec128 DECIMAL(30, 6),
                        dec256 DECIMAL(50, 6)
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("""
                    INSERT INTO ext_base VALUES
                    ('2026-01-01T00:01:00.000000Z', 'k1', 'alpha', '2025-05-01T00:00:00.000Z', '2025-05-01T00:00:01.000000Z', 'Infinity'::DOUBLE, 1.2m, 12.34m, 12345.67m, 123456.7890m, 123456789012345.123456m, 1234567890123456789012345.123456m),
                    ('2026-01-01T00:02:00.000000Z', 'k1', NULL, NULL, NULL, '-Infinity'::DOUBLE, NULL, NULL, NULL, NULL, NULL, NULL),
                    ('2026-01-01T00:03:00.000000Z', 'k1', '', '2024-01-01T00:00:00.000Z', '2026-06-01T00:00:00.000000Z', -0.0, 2.5m, 3.50m, 99.00m, 1.0000m, 2.000000m, 3.000000m),
                    ('2026-01-01T00:04:00.000000Z', NULL, 'beta', '2026-01-01T00:00:00.000Z', '2025-01-01T00:00:00.000000Z', 4.5, 3.0m, NULL, 10.00m, NULL, 5.000000m, NULL)
                    """);
            drainWalQueue();

            final String viewSelect = """
                    SELECT ts, sym,
                        count(*) OVER w AS cnt_all,
                        count(sym) OVER w AS cnt_sym,
                        count(vc) OVER w AS cnt_vc,
                        min(d) OVER w AS min_d,
                        max(d) OVER w AS max_d,
                        min(t2) OVER w AS min_t2,
                        max(t2) OVER w AS max_t2,
                        min(dbl) OVER w AS min_dbl,
                        max(dbl) OVER w AS max_dbl,
                        sum(dbl) OVER w AS sum_dbl,
                        count(dbl) OVER w AS cnt_dbl,
                        count(dec8) OVER w AS cnt_d8,
                        count(dec16) OVER w AS cnt_d16,
                        count(dec32) OVER w AS cnt_d32,
                        count(dec64) OVER w AS cnt_d64,
                        count(dec128) OVER w AS cnt_d128,
                        count(dec256) OVER w AS cnt_d256
                    FROM ext_base
                    WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')
                    """;
            final String oracleSql = """
                    SELECT ts, sym,
                        count(*) OVER w AS cnt_all,
                        count(sym) OVER w AS cnt_sym,
                        count(vc) OVER w AS cnt_vc,
                        min(d) OVER w AS min_d,
                        max(d) OVER w AS max_d,
                        min(t2) OVER w AS min_t2,
                        max(t2) OVER w AS max_t2,
                        min(dbl) OVER w AS min_dbl,
                        max(dbl) OVER w AS max_dbl,
                        sum(dbl) OVER w AS sum_dbl,
                        count(dbl) OVER w AS cnt_dbl,
                        count(dec8) OVER w AS cnt_d8,
                        count(dec16) OVER w AS cnt_d16,
                        count(dec32) OVER w AS cnt_d32,
                        count(dec64) OVER w AS cnt_d64,
                        count(dec128) OVER w AS cnt_d128,
                        count(dec256) OVER w AS cnt_d256
                    FROM (SELECT *, timestamp_floor('1d', ts) AS bucket FROM ext_base)
                    WINDOW w AS (PARTITION BY sym, bucket ORDER BY ts)
                    """;

            execute("CREATE LIVE VIEW lv_ext FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSelect);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv_ext");
                Assert.assertNotNull(instance);
                Assert.assertTrue(instance.getCompiledPlan().isBatch());
                assertAllFunctionsFusedIntoAnchorMap(instance);
                assertNoRefreshFaults("lv_ext");
                assertOracleEqualsView(oracleSql, "lv_ext");
            }

            // Restart and continue incrementally across day boundary.
            restartLiveViews();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                final LiveViewInstance restarted = engine.getLiveViewRegistry().getViewInstance("lv_ext");
                Assert.assertNotNull(restarted);
                assertRestoredFromTimeline("lv_ext", restarted);
                assertAllFunctionsFusedIntoAnchorMap(restarted);

                execute("""
                        INSERT INTO ext_base VALUES
                        ('2026-01-01T00:05:00.000000Z', 'k1', 'gamma', '2027-01-01T00:00:00.000Z', '2024-01-01T00:00:00.000000Z', 7.25, 4.1m, 5.25m, NULL, 9.5000m, NULL, 8.000000m),
                        ('2026-01-02T00:01:00.000000Z', 'k1', NULL, '2026-02-01T00:00:00.000Z', '2026-02-01T00:00:01.000000Z', NULL, NULL, 1.00m, 2.00m, 3.0000m, 4.000000m, 5.000000m)
                        """);
                drainWalQueue();
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv_ext");
                assertOracleEqualsView(oracleSql, "lv_ext");
            }
        });
    }

    @Test
    public void testVwemaRejectsSubUnitFractionalTimeConstant() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, price DOUBLE, volume DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO quotes VALUES
                    ('2026-01-01T00:00:01.000000Z', 'a', 100.0, 10.0),
                    ('2026-01-01T00:00:02.000000Z', 'a', 110.0, 20.0),
                    ('2026-01-01T00:00:03.000000Z', 'a', 120.0, 30.0)
                    """);
            execute("CREATE TABLE quotes_ns (ts TIMESTAMP_NS, sym SYMBOL, price DOUBLE, volume DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO quotes_ns VALUES
                    ('2026-01-01T00:00:01.000000000Z', 'a', 100.0, 10.0),
                    ('2026-01-01T00:00:02.000000000Z', 'a', 110.0, 20.0),
                    ('2026-01-01T00:00:03.000000000Z', 'a', 120.0, 30.0)
                    """);
            drainWalQueue();

            final ObjList<QueryEngine> engines = new ObjList<>(2);
            engines.add(QueryEngine.LEGACY);
            engines.add(QueryEngine.BATCH);

            final ObjList<String> subUnitQueries = new ObjList<>(4);
            final ObjList<String> subUnitTokens = new ObjList<>(4);
            subUnitQueries.add("SELECT ts, avg(price, 'minute', 0.5, volume) OVER (PARTITION BY sym ORDER BY ts) FROM quotes");
            subUnitTokens.add("0.5");
            subUnitQueries.add("SELECT ts, avg(price, 'second', 0.9, volume) OVER (ORDER BY ts) FROM quotes");
            subUnitTokens.add("0.9");
            subUnitQueries.add("SELECT ts, avg(price, 'microsecond', 0.5, volume) OVER (PARTITION BY sym ORDER BY ts) FROM quotes");
            subUnitTokens.add("0.5");
            subUnitQueries.add("SELECT ts, avg(price, 'microsecond', 0.5, volume) OVER (PARTITION BY sym ORDER BY ts) FROM quotes_ns");
            subUnitTokens.add("0.5");

            final ObjList<String> overflowQueries = new ObjList<>(4);
            final ObjList<String> overflowTokens = new ObjList<>(4);
            overflowQueries.add("SELECT ts, avg(price, 'second', 18446744073710, volume) OVER (PARTITION BY sym ORDER BY ts) FROM quotes");
            overflowTokens.add("18446744073710");
            overflowQueries.add("SELECT ts, avg(price, 'week', 30488, volume) OVER (PARTITION BY sym ORDER BY ts) FROM quotes_ns");
            overflowTokens.add("30488");
            overflowQueries.add("SELECT ts, avg(price, 'week', 15251, volume) OVER (PARTITION BY sym ORDER BY ts) FROM quotes_ns");
            overflowTokens.add("15251");
            overflowQueries.add("SELECT ts, avg(price, 'microsecond', 1e20, volume) OVER (ORDER BY ts) FROM quotes");
            overflowTokens.add("1e20");

            final String invalidKindSql = "SELECT ts, avg(price, 'invalid', 1.0, volume) OVER (PARTITION BY sym ORDER BY ts) FROM quotes";
            final String badLvSql = "CREATE LIVE VIEW lv_bad FLUSH EVERY 100ms START FROM BEGINNING AS "
                    + "SELECT ts, sym, avg(price, 'minute', 0.5, volume) OVER w v "
                    + "FROM quotes WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')";

            for (int e = 0; e < engines.size(); e++) {
                final QueryEngine qe = engines.getQuick(e);
                selectEngine(qe);
                for (int i = 0; i < subUnitQueries.size(); i++) {
                    final String sql = subUnitQueries.getQuick(i);
                    final int expectedPos = sql.indexOf(subUnitTokens.getQuick(i));
                    final SqlException ex = Assert.assertThrows(qe + ": " + sql, SqlException.class, () -> {
                        try (RecordCursorFactory factory = select(sql)) {
                            Assert.fail("expected SqlException for " + sql + ", got " + factory);
                        }
                    });
                    Assert.assertEquals(qe + ": " + sql, expectedPos, ex.getPosition());
                    TestUtils.assertContains(ex.getFlyweightMessage(), "time constant must be at least 1 unit in native timestamp precision");
                }
                for (int i = 0; i < overflowQueries.size(); i++) {
                    final String sql = overflowQueries.getQuick(i);
                    final int expectedPos = sql.indexOf(overflowTokens.getQuick(i));
                    final SqlException ex = Assert.assertThrows(qe + ": " + sql, SqlException.class, () -> {
                        try (RecordCursorFactory factory = select(sql)) {
                            Assert.fail("expected SqlException for " + sql + ", got " + factory);
                        }
                    });
                    Assert.assertEquals(qe + ": " + sql, expectedPos, ex.getPosition());
                    TestUtils.assertContains(ex.getFlyweightMessage(), "time constant is too large for native timestamp precision");
                }

                final SqlException kindEx = Assert.assertThrows(qe + ": invalid kind", SqlException.class, () -> {
                    try (RecordCursorFactory factory = select(invalidKindSql)) {
                        Assert.fail("expected SqlException for invalid kind, got " + factory);
                    }
                });
                Assert.assertEquals(invalidKindSql.indexOf("'invalid'"), kindEx.getPosition());
                TestUtils.assertContains(kindEx.getFlyweightMessage(), "invalid kind parameter");

                final SqlException lvEx = Assert.assertThrows(qe + " live view", SqlException.class, () -> execute(badLvSql));
                Assert.assertEquals(badLvSql.indexOf("0.5"), lvEx.getPosition());
                TestUtils.assertContains(lvEx.getFlyweightMessage(), "time constant must be at least 1 unit in native timestamp precision");
            }

            // Valid >= 1.0 and boundary max time constants succeed and agree between LEGACY and BATCH on TIMESTAMP and TIMESTAMP_NS.
            final ObjList<String> validQueries = new ObjList<>(3);
            validQueries.add("SELECT ts, avg(price, 'second', 1.9, volume) OVER (PARTITION BY sym ORDER BY ts) v FROM quotes");
            validQueries.add("SELECT ts, avg(price, 'second', 1.9, volume) OVER (PARTITION BY sym ORDER BY ts) v FROM quotes_ns");
            validQueries.add("SELECT ts, avg(price, 'week', 15250, volume) OVER (PARTITION BY sym ORDER BY ts) v FROM quotes_ns");
            for (int i = 0; i < validQueries.size(); i++) {
                final String validSql = validQueries.getQuick(i);
                final StringSink legacyOut = new StringSink();
                final StringSink batchOut = new StringSink();
                selectEngine(QueryEngine.LEGACY);
                printSql(validSql, legacyOut);
                selectEngine(QueryEngine.BATCH);
                printSql(validSql, batchOut);
                TestUtils.assertEquals(legacyOut, batchOut);
            }
        });
    }

    @Test
    public void testWhereInAndNotInSubqueryLiveViewsOnBothEngines() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE lookup (k SYMBOL)");
            execute("INSERT INTO lookup VALUES ('a'), ('b')");
            execute("""
                    INSERT INTO base VALUES
                    ('2026-01-01T00:01:00.000000Z', 'a', 5),
                    ('2026-01-01T00:02:00.000000Z', 'b', 8),
                    ('2026-01-01T00:03:00.000000Z', 'c', 15),
                    ('2026-01-01T00:04:00.000000Z', 'd', 3)
                    """);
            drainWalQueue();

            final String inSelect = "SELECT ts, g, x, sum(x) OVER w s "
                    + "FROM base WHERE g IN (SELECT k FROM lookup) "
                    + "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR DAILY '00:00')";
            final String notInSelect = "SELECT ts, g, x, sum(x) OVER w s "
                    + "FROM base WHERE g NOT IN (SELECT k FROM lookup) "
                    + "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR DAILY '00:00')";
            final String orInSelect = "SELECT ts, g, x, sum(x) OVER w s "
                    + "FROM base WHERE x > 10 OR g IN (SELECT k FROM lookup) "
                    + "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR DAILY '00:00')";
            final String inOracle = "SELECT ts, g, x, sum(x) OVER (PARTITION BY g, bucket ORDER BY ts) s "
                    + "FROM (SELECT ts, g, x, timestamp_floor('1d', ts) AS bucket FROM base WHERE g IN (SELECT k FROM lookup))";
            final String notInOracle = "SELECT ts, g, x, sum(x) OVER (PARTITION BY g, bucket ORDER BY ts) s "
                    + "FROM (SELECT ts, g, x, timestamp_floor('1d', ts) AS bucket FROM base WHERE g NOT IN (SELECT k FROM lookup))";
            final String orInOracle = "SELECT ts, g, x, sum(x) OVER (PARTITION BY g, bucket ORDER BY ts) s "
                    + "FROM (SELECT ts, g, x, timestamp_floor('1d', ts) AS bucket FROM base WHERE x > 10 OR g IN (SELECT k FROM lookup))";

            execute("CREATE LIVE VIEW lv_in FLUSH EVERY 100ms START FROM BEGINNING AS " + inSelect);
            execute("CREATE LIVE VIEW lv_not_in FLUSH EVERY 100ms START FROM BEGINNING AS " + notInSelect);
            execute("CREATE LIVE VIEW lv_or_in FLUSH EVERY 100ms START FROM BEGINNING AS " + orInSelect);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv_in");
                assertNoRefreshFaults("lv_not_in");
                assertNoRefreshFaults("lv_or_in");
                assertOracleEqualsView(inOracle, "lv_in");
                assertOracleEqualsView(notInOracle, "lv_not_in");
                assertOracleEqualsView(orInOracle, "lv_or_in");

                // Grow both base and lookup; refresh incrementally.
                execute("INSERT INTO lookup VALUES ('d')");
                execute("""
                        INSERT INTO base VALUES
                        ('2026-01-01T00:05:00.000000Z', 'a', 7),
                        ('2026-01-01T00:06:00.000000Z', 'd', 4),
                        ('2026-01-01T00:07:00.000000Z', 'e', 20)
                        """);
                drainWalQueue();
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv_in");
                assertNoRefreshFaults("lv_not_in");
                assertNoRefreshFaults("lv_or_in");
                // Re-querying lv_in / lv_not_in / lv_or_in after lookup grew matches the incremental rows
                // for the newly added commits; check exact expected rows deterministically.
                assertQuery("SELECT ts, g, x, s FROM lv_in ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts")
                        .sizeMayVary()
                        .returns("""
                                ts\tg\tx\ts
                                2026-01-01T00:01:00.000000Z\ta\t5\t5.0
                                2026-01-01T00:02:00.000000Z\tb\t8\t8.0
                                2026-01-01T00:05:00.000000Z\ta\t7\t12.0
                                2026-01-01T00:06:00.000000Z\td\t4\t4.0
                                """);
                assertQuery("SELECT ts, g, x, s FROM lv_not_in ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts")
                        .sizeMayVary()
                        .returns("""
                                ts\tg\tx\ts
                                2026-01-01T00:03:00.000000Z\tc\t15\t15.0
                                2026-01-01T00:04:00.000000Z\td\t3\t3.0
                                2026-01-01T00:07:00.000000Z\te\t20\t20.0
                                """);
                assertQuery("SELECT ts, g, x, s FROM lv_or_in ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts")
                        .sizeMayVary()
                        .returns("""
                                ts\tg\tx\ts
                                2026-01-01T00:01:00.000000Z\ta\t5\t5.0
                                2026-01-01T00:02:00.000000Z\tb\t8\t8.0
                                2026-01-01T00:03:00.000000Z\tc\t15\t15.0
                                2026-01-01T00:05:00.000000Z\ta\t7\t12.0
                                2026-01-01T00:06:00.000000Z\td\t4\t4.0
                                2026-01-01T00:07:00.000000Z\te\t20\t20.0
                                """);
            }

            // Cross-engine upgrade: view created & seeded on LEGACY must restart & refresh cleanly on BATCH.
            execute("DROP LIVE VIEW lv_in");
            execute("DROP LIVE VIEW lv_not_in");
            execute("DROP LIVE VIEW lv_or_in");
            selectEngine(QueryEngine.LEGACY);
            execute("CREATE LIVE VIEW lv_upgrade FLUSH EVERY 100ms START FROM BEGINNING AS " + inSelect);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv_upgrade");
                assertOracleEqualsView(inOracle, "lv_upgrade");
            }

            selectEngine(QueryEngine.BATCH);
            restartLiveViews();
            execute("INSERT INTO base VALUES ('2026-01-01T00:08:00.000000Z', 'b', 9)");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                final LiveViewInstance upgraded = engine.getLiveViewRegistry().getViewInstance("lv_upgrade");
                Assert.assertNotNull(upgraded);
                Assert.assertTrue(upgraded.getCompiledPlan().isBatch());
                Assert.assertFalse(upgraded.isInvalid());
                Assert.assertFalse(upgraded.isCheckpointRecoveryBlocked());
                assertNoRefreshFaults("lv_upgrade");
                assertOracleEqualsView(inOracle, "lv_upgrade");
            }
        });
    }

    private static void assertAllFunctionsFusedIntoAnchorMap(LiveViewInstance instance) {
        final LiveViewWindow window = instance.getAnchorWindow();
        Assert.assertNotNull("expected anchor window", window);
        Assert.assertTrue("expected window state fusion active", window.isWindowStateFused());
        final ObjList<WindowFunction> functions = instance.getCompiledPlan().getWindowFactory().getWindowFunctions();
        Assert.assertTrue(functions.size() > 0);
        for (int i = 0, n = functions.size(); i < n; i++) {
            final WindowFunction fn = functions.getQuick(i);
            Assert.assertTrue("function " + i + " must be owned by fused window state", fn.isWindowStateOwned());
            Assert.assertTrue(
                    "fused function " + i + " must not keep a private partition map open",
                    fn.getPartitionMap() == null || !fn.getPartitionMap().isOpen()
            );
        }
    }

    private static int findFirstPartitionStateOffset(byte[] snapshot) {
        final ByteBuffer buf = ByteBuffer.wrap(snapshot).order(ByteOrder.LITTLE_ENDIAN);
        final int keyCount = buf.getInt();
        final IntList keyTypes = new IntList();
        for (int i = 0; i < keyCount; i++) {
            keyTypes.add(buf.getInt());
        }
        buf.getLong(); // partitions
        for (int i = 0; i < keyCount; i++) {
            if (ColumnType.tagOf(keyTypes.getQuick(i)) == ColumnType.STRING) {
                final int len = buf.getInt();
                buf.position(buf.position() + Math.max(len, 0) * Character.BYTES);
            } else {
                buf.position(buf.position() + ColumnType.sizeOf(keyTypes.getQuick(i)));
            }
        }
        buf.getLong(); // stateLen
        return buf.position();
    }

    private static void foldFusedBatchRange(
            LiveViewCompiledPlan plan,
            BatchLiveViewWindowFactory wf,
            LiveViewWindow anchorWindow,
            SqlExecutionContextImpl context,
            long lo,
            long hi,
            long expectedRows
    ) throws SqlException {
        try (RecordCursor base = wf.openAppliedInput(plan, anchorWindow, context, lo, hi);
             RecordCursor window = wf.getIncrementalCursor(base, context)) {
            final RecordCursor out = plan.wrapWindowOutput(window, context);
            long rows = 0;
            while (out.hasNext()) {
                rows++;
            }
            Assert.assertEquals(expectedRows, rows);
        }
    }

    private static void putLongLE(byte[] bytes, int offset, long value) {
        ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).putLong(offset, value);
    }

    private void assertKeyedClosedSegmentMultipleInternalBoundariesOnBatch(boolean isSparse) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 2);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_KEYED_SCAN_INDEX_OPEN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_SPARSE_PUBLICATION_ENABLED, Boolean.toString(isSparse));
        assertMemoryLeak(() -> {
            selectEngine(QueryEngine.BATCH);
            execute("CREATE TABLE ticks (ts TIMESTAMP, sym SYMBOL CAPACITY 128 INDEX, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");

            final String viewSelect = """
                    SELECT ts, sym, v,
                        sum(v) OVER w AS sum_v,
                        count(v) OVER w AS cnt_v,
                        min(v) OVER w AS min_v,
                        max(v) OVER w AS max_v
                    FROM ticks
                    WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')
                    """;
            final String oracleSql = """
                    SELECT ts, sym, v,
                        sum(v) OVER w AS sum_v,
                        count(v) OVER w AS cnt_v,
                        min(v) OVER w AS min_v,
                        max(v) OVER w AS max_v
                    FROM (SELECT ts, sym, v, timestamp_floor('1d', ts) AS bucket FROM ticks)
                    WINDOW w AS (PARTITION BY sym, bucket ORDER BY ts)
                    """;

            // Seed commit 0 (seals boundary B0 in Day 1).
            execute("""
                    INSERT INTO ticks
                    SELECT ('2026-01-01T01:00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000_000),
                           'sym_' || ((x - 1) % 20),
                           (x % 10)::DOUBLE + 1.0
                    FROM long_sequence(40)
                    """);
            drainWalQueue();
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSelect);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);

                // Five more commits inside Day 1 so Day 1 carries 6 internal sealed boundaries (B0..B5).
                for (int c = 1; c <= 5; c++) {
                    execute("INSERT INTO ticks "
                            + "SELECT ('2026-01-01T0" + (c + 1) + ":00:00.000000Z'::TIMESTAMP + (x - 1) * 1_000_000), "
                            + "'sym_' || ((x - 1) % 20), "
                            + "((x + " + c + ") % 15)::DOUBLE + 1.0 "
                            + "FROM long_sequence(40)");
                    drainWalQueue();
                    setCurrentMicros(currentMicros + 500_000L);
                    driveRefreshToQuiescence(job);
                }

                // Day 2 closes Day 1 and seals boundary B6 above it.
                execute("""
                        INSERT INTO ticks VALUES
                        ('2026-01-02T01:00:00.000000Z', 'sym_0', 5.0),
                        ('2026-01-02T01:00:01.000000Z', 'sym_3', 6.0),
                        ('2026-01-02T01:00:02.000000Z', 'sym_7', 7.0)
                        """);
                drainWalQueue();
                setCurrentMicros(currentMicros + 500_000L);
                driveRefreshToQuiescence(job);

                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertTrue(instance.getCompiledPlan().isBatch());
                assertAllFunctionsFusedIntoAnchorMap(instance);

                final LongList before = snapshotTimelinePositions(instance);
                Assert.assertTrue("expected >= 6 boundaries before repair, got " + (before.size() / 2), before.size() / 2 >= 6);
                assertTimelinePositionsMatchView(before, "lv", "before repair (isSparse=" + isSparse + ")");

                // Pick boundary B3's timestamp so one late row lands before B0, one between B1 and B2, and one tied on B3.
                final long b3Ts = before.getQuick(3 * 2);
                final long scanBefore = instance.getO3ReplayScanRows();
                execute("INSERT INTO ticks VALUES "
                        + "('2026-01-01T00:30:00.000000Z', 'sym_3', 100.0), "
                        + "('2026-01-01T02:30:00.000000Z', 'sym_3', 200.0), "
                        + "(" + b3Ts + ", 'sym_3', 300.0)");
                drainWalQueue();
                setCurrentMicros(currentMicros + 500_000L);
                driveRefreshToQuiescence(job);

                final long scannedRows = instance.getO3ReplayScanRows() - scanBefore;
                Assert.assertEquals("closed-segment keyed replay must run (isSparse=" + isSparse + ")",
                        1L, job.getStatsForTest().get(KEYED_REPLAY_SEGMENT_COUNT));
                if (isSparse) {
                    Assert.assertEquals(1L, job.getStatsForTest().get(SPARSE_PUBLICATION_COUNT));
                    Assert.assertEquals(0L, job.getStatsForTest().get(SPARSE_PUBLICATION_FALLBACK_COUNT));
                } else {
                    Assert.assertEquals(0L, job.getStatsForTest().get(SPARSE_PUBLICATION_COUNT));
                }
                Assert.assertTrue("keyed replay must scan O(key rows), not all 240 Day-1 rows; scanned=" + scannedRows,
                        scannedRows > 0 && scannedRows <= 30);
                assertNoRefreshFaults("lv");
                assertOracleEqualsView(oracleSql, "lv");

                // Every internal boundary B0..B5 and Day-2 boundary B6 must carry exact cumulative lvRowPosition.
                final LongList after = snapshotTimelinePositions(instance);
                Assert.assertEquals(before.size(), after.size());
                assertTimelinePositionsMatchView(after, "lv", "after repair (isSparse=" + isSparse + ")");
            }

            // Restart must restore cleanly from the repaired timeline, then handle another O3 row and forward rows.
            restartLiveViews();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                final LiveViewInstance restarted = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(restarted);
                assertRestoredFromTimeline("lv", restarted);
                Assert.assertTrue(restarted.getCompiledPlan().isBatch());

                execute("""
                        INSERT INTO ticks VALUES
                        ('2026-01-01T01:30:00.000000Z', 'sym_5', 55.0),
                        ('2026-01-02T02:00:00.000000Z', 'sym_3', 8.0),
                        ('2026-01-02T02:00:01.000000Z', 'sym_5', 9.0)
                        """);
                drainWalQueue();
                setCurrentMicros(currentMicros + 500_000L);
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
                assertOracleEqualsView(oracleSql, "lv");
                final LongList afterSecond = snapshotTimelinePositions(restarted);
                assertTimelinePositionsMatchView(afterSecond, "lv", "after restart + second O3 (isSparse=" + isSparse + ")");
            }
        });
    }

    private void assertTimelinePositionsMatchView(LongList pairs, String viewName, String label) throws SqlException {
        final StringSink countSink = new StringSink();
        for (int i = 0, n = pairs.size(); i < n; i += 2) {
            final long boundaryTs = pairs.getQuick(i);
            final long recordedPos = pairs.getQuick(i + 1);
            countSink.clear();
            printSql("SELECT count() FROM " + viewName + " WHERE ts <= " + boundaryTs, countSink);
            final String text = countSink.toString().trim();
            final long actualCount = Long.parseLong(text.substring(text.indexOf('\n') + 1).trim());
            Assert.assertEquals(
                    label + " boundary #" + (i / 2) + " (ts=" + boundaryTs + ") lvRowPosition mismatch",
                    actualCount,
                    recordedPos
            );
        }
    }

    private static LongList scanIndexedValues(
            BatchLiveViewWindowFactory wf,
            PageFrameRecordCursorFactory pff,
            int keyColumn,
            IntList symbolKeys,
            SqlExecutionContextImpl context
    ) throws SqlException {
        final LongList values = new LongList();
        try (LiveViewFrameScan scan = new LiveViewFrameScan()) {
            scan.ofAppliedRangeIndexed(
                    wf.getInputProjection(),
                    pff,
                    Long.MIN_VALUE + 1,
                    Long.MAX_VALUE,
                    keyColumn,
                    symbolKeys,
                    Long.MAX_VALUE,
                    context
            );
            final Record rec = scan.getRecord();
            while (scan.hasNext()) {
                values.add(rec.getLong(2));
            }
        }
        return values;
    }

    private LongList snapshotTimelinePositions(LiveViewInstance instance) {
        final LongList pairs = new LongList();
        final TableToken lvToken = instance.getLiveViewToken();
        try (
                Path checkpointsDir = new Path().of(configuration.getDbRoot())
                        .concat(lvToken)
                        .concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME);
                LiveViewCheckpointMetaStore store = new LiveViewCheckpointMetaStore(configuration);
                LiveViewCheckpointTimelineReader reader = new LiveViewCheckpointTimelineReader(configuration);
                LiveViewCheckpointRowPositionDeltaReader deltaReader = new LiveViewCheckpointRowPositionDeltaReader(configuration)
        ) {
            store.of(checkpointsDir);
            reader.of(checkpointsDir);
            deltaReader.of(checkpointsDir);
            try (LiveViewCheckpointGenerationPin pin = store.pin()) {
                reader.iterateAll(pin.getTimelineRootRef(), entry -> {
                    pairs.add(entry.maxTimestamp);
                    pairs.add(deltaReader.effectivePosition(pin.getRowPositionDeltaRootRef(), entry));
                });
            }
        }
        return pairs;
    }

    private void assertBatchSnapshotRestoreThrowsTimelineInvalid(String sql, byte[] corruptedBytes) throws SqlException {
        try (SqlExecutionContextImpl context = new UncheckedLiveViewCompileContext()) {
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = engine.select(sql, context);
                 MemoryCARW payload = Vm.getCARWInstance(65_536, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)) {
                final LiveViewCompiledPlan plan = LiveViewCompiledPlan.of(factory, 0);
                Assert.assertTrue(plan.isBatch());
                plan.getWindowFactory().openForLiveViewRestore(context);
                for (byte b : corruptedBytes) {
                    payload.putByte(b);
                }
                final WindowFunction fn = plan.getWindowFactory().getWindowFunctions().getQuick(0);
                final CairoException ex = Assert.assertThrows(
                        CairoException.class,
                        () -> LiveViewFunctionSnapshot.restore(payload, 0, corruptedBytes.length, fn)
                );
                Assert.assertEquals(CairoException.LV_CHECKPOINT_TIMELINE_INVALID, ex.getErrno());
            }
        }
    }

    private void assertOracleEqualsView(String oracleSql, String viewName) throws SqlException {
        final QueryEngine saved = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        try {
            TestUtils.assertSqlCursors(
                    engine,
                    sqlExecutionContext,
                    "(" + oracleSql + ") ORDER BY 1, 2",
                    "(" + viewName + ") ORDER BY 1, 2",
                    LOG,
                    true
            );
        } finally {
            sqlExecutionContext.setQueryEngine(saved);
        }
    }

    private void restartLiveViews() {
        engine.getLiveViewRegistry().clear();
        engine.buildViewGraphs();
    }

    private void selectEngine(QueryEngine selected) {
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, selected == QueryEngine.BATCH ? "batch" : "legacy");
        sqlExecutionContext.setQueryEngine(selected);
    }

    private byte[] snapshotBatchWindowFunction(String sql) throws SqlException {
        try (SqlExecutionContextImpl context = new UncheckedLiveViewCompileContext()) {
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = engine.select(sql, context);
                 MemoryCARW payload = Vm.getCARWInstance(65_536, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)) {
                final LiveViewCompiledPlan plan = LiveViewCompiledPlan.of(factory, 0);
                Assert.assertTrue(plan.isBatch());
                final BatchLiveViewWindowFactory wf = (BatchLiveViewWindowFactory) plan.getWindowFactory();
                try (RecordCursor base = wf.openAppliedInput(plan, context, Long.MIN_VALUE + 1, Long.MAX_VALUE);
                     RecordCursor window = wf.getIncrementalCursor(plan.wrapWindowInput(base, context), context)) {
                    final RecordCursor out = plan.wrapWindowOutput(window, context);
                    while (out.hasNext()) {
                        // fold all rows into kernel state
                    }
                }
                LiveViewFunctionSnapshot.write(payload, wf.getWindowFunctions().getQuick(0));
                final byte[] bytes = new byte[(int) payload.getAppendOffset()];
                for (int i = 0; i < bytes.length; i++) {
                    bytes[i] = payload.getByte(i);
                }
                return bytes;
            }
        }
    }
}
