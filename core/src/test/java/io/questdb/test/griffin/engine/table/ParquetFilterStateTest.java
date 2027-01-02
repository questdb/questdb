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

package io.questdb.test.griffin.engine.table;

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.TableReader;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.batch.kernel.NativeRuntimeFilters;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.table.ParquetFilterState;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Unit and integration tests for {@link ParquetFilterState}: static and dynamic row-group filter
 * deduplication, stateless look-ahead probes, {@code isClearStaticConditions} close vs release
 * semantics, {@code resetIteration} counter preservation, mmap/IO page-index slicing, and
 * {@link MemoryTracker} leak-free release.
 */
public class ParquetFilterStateTest extends AbstractCairoTest {

    @Test
    public void testRowGroupFilterDeduplicationAndCloseVsReleaseLifecycle() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE pq_state_t AS (
                        SELECT x k,
                               ('2024-01-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO pq_state_t VALUES (10_001, '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE pq_state_t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");

            final PushdownFilterCondition staticCond = new PushdownFilterCondition("k", 0, ColumnType.LONG, PushdownFilterCondition.OP_GT);
            staticCond.addValueFunction(LongConstant.newInstance(100_000L));
            final ObjList<PushdownFilterCondition> staticConds = new ObjList<>();
            staticConds.add(staticCond);

            final PushdownFilterCondition dynamicCond = new PushdownFilterCondition("k", 0, ColumnType.LONG, PushdownFilterCondition.OP_LT);
            dynamicCond.addValueFunction(LongConstant.newInstance(0L));
            final ObjList<PushdownFilterCondition> dynamicConds = new ObjList<>();
            dynamicConds.add(dynamicCond);

            try (TableReader reader = engine.getReader("pq_state_t");
                 MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 0, MemoryTrackerWorkload.QUERY)) {
                reader.openPartition(0);
                final ParquetPartitionDecoder decoder = reader.getAndInitParquetPartitionDecoder(0);
                final ParquetMetaFileReader meta = decoder.metadata();
                Assert.assertTrue(meta.getRowGroupCount() > 0);

                final AtomicInteger listenerCalls = new AtomicInteger();
                try (ParquetFilterState state = new ParquetFilterState(staticConds)) {
                    Assert.assertTrue(state.hasActiveFilter());
                    state.initStaticConditions(sqlExecutionContext);
                    state.prepareForPartition(meta, false);
                    Assert.assertTrue(state.hasFilterList());
                    Assert.assertTrue(state.hasStaticEntries());

                    // Stateless probe never increments skippedRowGroups.
                    Assert.assertTrue(state.canSkipRowGroupStateless(0, meta));
                    Assert.assertEquals(0L, state.getSkippedRowGroups());

                    // Repeated evaluations of the same (partition, rowGroup) deduplicate the skip count.
                    Assert.assertTrue(state.canSkipRowGroup(0, 0, meta));
                    Assert.assertEquals(1L, state.getSkippedRowGroups());
                    Assert.assertTrue(state.canSkipRowGroup(0, 0, meta));
                    Assert.assertEquals(1L, state.getSkippedRowGroups());

                    // resetIteration(false) keeps skippedRowGroups (IoRowGroups.reset semantics).
                    state.resetIteration(false);
                    Assert.assertEquals(1L, state.getSkippedRowGroups());
                    Assert.assertFalse(state.hasFilterList());

                    // resetIteration(true) zeroes skippedRowGroups (Fwd/Bwd.toTop semantics).
                    state.resetIteration(true);
                    Assert.assertEquals(0L, state.getSkippedRowGroups());

                    // close() (releaseExecution with isClearStaticConditions=false) preserves static conditions across reopen.
                    state.close();
                    Assert.assertTrue(state.hasActiveFilter());
                    state.prepareForPartition(meta, false);
                    Assert.assertTrue(state.canSkipRowGroup(0, 0, meta));
                    Assert.assertEquals(1L, state.getSkippedRowGroups());
                    state.close();

                    // Combined static (non-skipping) + dynamic (skipping) attributes skip to dynamic condition index 0.
                    final PushdownFilterCondition nonSkippingStatic = new PushdownFilterCondition("k", 0, ColumnType.LONG, PushdownFilterCondition.OP_GE);
                    nonSkippingStatic.addValueFunction(LongConstant.newInstance(0L));
                    final ObjList<PushdownFilterCondition> combinedStatic = new ObjList<>();
                    combinedStatic.add(nonSkippingStatic);
                    final AtomicInteger reportedDynamicIdx = new AtomicInteger(-1);
                    try {
                        state.open(combinedStatic, tracker);
                        state.setDynamicPushdownConditions(dynamicConds, reportedDynamicIdx::set);
                        state.prepareForPartition(meta, true);
                        Assert.assertTrue(state.canSkipRowGroup(0, 0, meta));
                        Assert.assertEquals(0, reportedDynamicIdx.get());
                        Assert.assertEquals(1L, state.getSkippedRowGroups());
                    } finally {
                        nonSkippingStatic.close();
                    }
                    Assert.assertNull(state.releaseExecution(null, true));
                    Assert.assertEquals(0L, tracker.getUsed());

                    // Explicit-IO lifecycle with MemoryTracker and dynamic listener deduplication.
                    state.open(null, tracker);
                    Assert.assertFalse(state.hasActiveFilter());
                    state.setDynamicPushdownConditions(dynamicConds, prunedIdx -> listenerCalls.incrementAndGet());
                    Assert.assertTrue(state.hasActiveFilter());
                    state.prepareForPartition(meta, true);
                    Assert.assertTrue(state.canSkipRowGroup(0, 0, meta));
                    Assert.assertEquals(1, listenerCalls.get());
                    Assert.assertEquals(1L, state.getSkippedRowGroups());

                    // Second probe on same (0, 0) must not notify listener or double-count skip.
                    Assert.assertTrue(state.canSkipRowGroup(0, 0, meta));
                    Assert.assertEquals(1, listenerCalls.get());
                    Assert.assertEquals(1L, state.getSkippedRowGroups());

                    // releaseExecution(null, true) clears static & dynamic conditions and releases all tracked memory.
                    Assert.assertNull(state.releaseExecution(null, true));
                    Assert.assertFalse(state.hasActiveFilter());
                    Assert.assertEquals(0L, state.getSkippedRowGroups());
                    Assert.assertEquals(0L, tracker.getUsed());
                } finally {
                    staticCond.close();
                    dynamicCond.close();
                    Assert.assertEquals(0L, tracker.getUsed());
                }
            }
        });
    }

    @Test
    public void testSliceCursorAndPrefixTrimWithMemoryTracker() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE pq_slice_t AS (
                        SELECT x k,
                               ('2024-01-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO pq_slice_t VALUES (5_001, '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE pq_slice_t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");

            try (TableReader reader = engine.getReader("pq_slice_t");
                 MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 0, MemoryTrackerWorkload.QUERY);
                 ParquetFilterState state = new ParquetFilterState()) {
                reader.openPartition(0);
                final ParquetPartitionDecoder decoder = reader.getAndInitParquetPartitionDecoder(0);
                final ParquetMetaFileReader meta = decoder.metadata();
                final IntList colIndexes = new IntList();
                colIndexes.add(0);
                colIndexes.add(1);

                state.open(null, tracker);
                state.prepareMmapSlicing(decoder, reader.getMetadata(), colIndexes);
                Assert.assertTrue(state.projectedRowGroupBytes(meta, 0) > 0L);

                // Forward slicing bounded to 2_000 rows per slice produces [0, 2000), [2000, 4000), [4000, 5000).
                Assert.assertTrue(state.prepareMmapBatchSlices(decoder, meta, reader, 0, 0L, 5_000L, 2_000L, 1_000, 1, false, false, false));
                Assert.assertTrue(state.hasPendingSlices());
                Assert.assertEquals(0L, state.nextSliceLo());
                Assert.assertEquals(2_000L, state.nextSliceHi());
                state.advanceSlice();

                // Prefix trim rewinds cursor and shrinks slice lower bound.
                state.rewindAndTrimSliceLo(500L);
                Assert.assertEquals(500L, state.nextSliceLo());
                Assert.assertEquals(2_000L, state.nextSliceHi());
                state.advanceSlice();
                Assert.assertEquals(2_000L, state.nextSliceLo());
                Assert.assertEquals(4_000L, state.nextSliceHi());
                state.advanceSlice();
                Assert.assertEquals(4_000L, state.nextSliceLo());
                Assert.assertEquals(5_000L, state.nextSliceHi());
                state.advanceSlice();
                Assert.assertFalse(state.hasPendingSlices());

                // Backward row-id-order-sensitive slicing produces descending chunks with rewindAndTrimSliceHi.
                Assert.assertTrue(state.prepareMmapBatchSlices(decoder, meta, reader, 0, 0L, 5_000L, 2_000L, 1_000, 4, false, true, true));
                Assert.assertEquals(3_000L, state.nextSliceLo());
                Assert.assertEquals(5_000L, state.nextSliceHi());
                state.advanceSlice();
                state.rewindAndTrimSliceHi(4_500L);
                Assert.assertEquals(3_000L, state.nextSliceLo());
                Assert.assertEquals(4_500L, state.nextSliceHi());
                state.advanceSlice();

                // Non-zero rgLocalLo with unbounded rowLimit (explicit-IO buildIoRowGroupSlices path) must never overflow.
                state.clearPendingSlices();
                Assert.assertTrue(state.buildIoRowGroupSlices(meta, 0, -1, 1_234L, 4_567L, false, false, 1_000, 4L));
                Assert.assertTrue(state.hasPendingSlices());
                Assert.assertEquals(1_234L, state.nextSliceLo());
                Assert.assertEquals(4_567L, state.nextSliceHi());
                state.advanceSlice();
                Assert.assertFalse(state.hasPendingSlices());

                // Release frees every slicing and filter buffer tracked by MemoryTracker.
                Assert.assertNull(state.releaseExecution(null, true));
                Assert.assertFalse(state.hasPendingSlices());
                Assert.assertEquals(0L, tracker.getUsed());
            }
        });
    }

    @Test
    public void testPruneRowGroupPagesEmptyThenEnsureSliceBuffersHasZeroLeak() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 2_048);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE pq_empty_then_slice AS (
                        SELECT x k,
                               ('2024-01-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO pq_empty_then_slice VALUES (10_001, '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE pq_empty_then_slice CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");

            final PushdownFilterCondition impossibleCond = new PushdownFilterCondition("k", 0, ColumnType.LONG, PushdownFilterCondition.OP_GT);
            impossibleCond.addValueFunction(LongConstant.newInstance(999_999L));
            final ObjList<PushdownFilterCondition> conds = new ObjList<>();
            conds.add(impossibleCond);
            final IntList colIndexes = new IntList();
            colIndexes.add(0);
            colIndexes.add(1);

            try (TableReader reader = engine.getReader("pq_empty_then_slice");
                 MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 0, MemoryTrackerWorkload.QUERY);
                 ParquetFilterState state = new ParquetFilterState()) {
                reader.openPartition(0);
                final ParquetPartitionDecoder decoder = reader.getAndInitParquetPartitionDecoder(0);
                decoder.ensureMmapPageIndex();
                final ParquetMetaFileReader meta = decoder.metadata();
                Assert.assertTrue("expected loaded page index", meta.getPageIndexPtr() != 0L);

                // Regression for HIGH-1: pruneRowGroupPagesEmpty allocates tmpPruneRanges before pendingSlices;
                // subsequent ensureSliceBuffers() must reuse that tmpPruneRanges instead of overwriting/leaking it.
                state.open(conds, tracker);
                state.prepareForPartition(meta, false);
                final long usedBeforePrune = tracker.getUsed();
                state.pruneRowGroupPagesEmpty(meta, 0);
                Assert.assertTrue("pruneRowGroupPagesEmpty must allocate and track tmpPruneRanges", tracker.getUsed() > usedBeforePrune);

                state.prepareMmapSlicing(decoder, reader.getMetadata(), colIndexes);
                Assert.assertFalse(state.prepareMmapBatchSlices(decoder, meta, reader, 0, 0L, 10_000L, 2_000L, 1_000, 2, false, false, false));

                Assert.assertNull(state.releaseExecution(null, true));
                Assert.assertEquals(0L, tracker.getUsed());
            } finally {
                impossibleCond.close();
            }
        });
    }

    @Test
    public void testBuildIoSlicesDirectOverflowGuardsAndBackwardDescendingSlices() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 2_048);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE pq_bwd_slice AS (
                        SELECT x k,
                               ('2024-01-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO pq_bwd_slice VALUES (20_001, '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE pq_bwd_slice CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");

            final IntList colIndexes = new IntList();
            colIndexes.add(0);
            colIndexes.add(1);

            try (TableReader reader = engine.getReader("pq_bwd_slice");
                 MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 0, MemoryTrackerWorkload.QUERY);
                 ParquetFilterState state = new ParquetFilterState()) {
                reader.openPartition(0);
                final ParquetPartitionDecoder decoder = reader.getAndInitParquetPartitionDecoder(0);
                final ParquetMetaFileReader meta = decoder.metadata();

                // Direct buildIoRowGroupSlices on fresh state (HIGH-1) + non-positive minSlice guard (MEDIUM-1).
                state.open(null, tracker);
                Assert.assertTrue(state.buildIoRowGroupSlices(meta, 0, -1, 100L, 500L, true, false, 0, 4L));
                Assert.assertEquals(100L, state.nextSliceLo());
                Assert.assertEquals(500L, state.nextSliceHi());
                state.advanceSlice();
                Assert.assertFalse(state.hasPendingSlices());

                state.clearPendingSlices();
                Assert.assertTrue(state.buildIoRowGroupSlices(meta, 0, -1, 100L, 500L, true, true, -10, 4L));
                Assert.assertEquals(100L, state.nextSliceLo());
                Assert.assertEquals(500L, state.nextSliceHi());
                state.advanceSlice();
                Assert.assertFalse(state.hasPendingSlices());

                // Overflow-safe appendBoundedSlice with rowLimit near Long.MAX_VALUE (MEDIUM-1), forward & backward.
                state.prepareMmapSlicing(decoder, reader.getMetadata(), colIndexes);
                Assert.assertTrue(state.prepareMmapBatchSlices(decoder, meta, reader, 0, 100L, 500L, Long.MAX_VALUE - 5L, 1_000, 1, false, false, false));
                Assert.assertEquals(100L, state.nextSliceLo());
                Assert.assertEquals(500L, state.nextSliceHi());
                state.advanceSlice();
                Assert.assertFalse(state.hasPendingSlices());

                Assert.assertTrue(state.prepareMmapBatchSlices(decoder, meta, reader, 0, 100L, 500L, Long.MAX_VALUE - 5L, 1_000, 1, false, true, false));
                Assert.assertEquals(100L, state.nextSliceLo());
                Assert.assertEquals(500L, state.nextSliceHi());
                state.advanceSlice();
                Assert.assertFalse(state.hasPendingSlices());

                // Backward non-row-id-order-sensitive multi-page slicing emits strictly descending contiguous slices.
                Assert.assertTrue(state.prepareMmapBatchSlices(decoder, meta, reader, 0, 0L, 20_000L, 100_000L, 1_000, 4, false, true, false));
                long expectedHi = 20_000L;
                int sliceCount = 0;
                while (state.hasPendingSlices()) {
                    final long sLo = state.nextSliceLo();
                    final long sHi = state.nextSliceHi();
                    Assert.assertEquals(expectedHi, sHi);
                    Assert.assertTrue("slice must be non-empty", sLo < sHi);
                    expectedHi = sLo;
                    sliceCount++;
                    state.advanceSlice();
                }
                Assert.assertEquals(0L, expectedHi);
                Assert.assertTrue("expected multiple descending slices, got " + sliceCount, sliceCount > 1);

                Assert.assertNull(state.releaseExecution(null, true));
                Assert.assertEquals(0L, tracker.getUsed());
            }
        });
    }

    @Test
    public void testDynamicPageFiltersStubsAndPageStatsAccounting() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 2_048);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE pq_rf_pages AS (
                        SELECT x k,
                               ('2024-01-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO pq_rf_pages VALUES (20_001, '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE pq_rf_pages CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            execute("CREATE TABLE pq_rf_dim AS (SELECT (x + 19_000)::LONG dk FROM long_sequence(20))");

            final long keyDescAddr = Unsafe.malloc(NativeRuntimeFilters.KEY_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
            long rfHandle = 0;
            try (TableReader reader = engine.getReader("pq_rf_pages");
                 MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 0, MemoryTrackerWorkload.QUERY);
                 ParquetFilterState state = new ParquetFilterState()) {
                Unsafe.putInt(keyDescAddr + NativeRuntimeFilters.KEY_DESC_TYPE_OFFSET, ColumnType.LONG);
                Unsafe.putInt(keyDescAddr + NativeRuntimeFilters.KEY_DESC_IS_NULL_EQUAL_OFFSET, 0);
                rfHandle = NativeRuntimeFilters.create(keyDescAddr, 1, Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT));
                NativeRuntimeFilters.setEmpty(rfHandle);

                reader.openPartition(0);
                final ParquetPartitionDecoder decoder = reader.getAndInitParquetPartitionDecoder(0);
                decoder.ensureMmapPageIndex();
                final ParquetMetaFileReader meta = decoder.metadata();

                final IntList writerIndexes = new IntList();
                writerIndexes.add(0);
                final IntList colTypes = new IntList();
                colTypes.add(ColumnType.LONG);
                final LongList rfHandles = new LongList();
                rfHandles.add(rfHandle);

                final IntList colIndexes = new IntList();
                colIndexes.add(0);
                colIndexes.add(1);

                final AtomicLong statsCalls = new AtomicLong();
                // 1) hasStubs = true populates getPageIndexFilterStubs() for explicit-IO PageIndexTask.
                state.open(null, tracker);
                state.setDynamicPageFilters(writerIndexes, colTypes, rfHandles, (idx, pruned, total) -> statsCalls.incrementAndGet(), true);
                state.prepareForPartition(meta, true);
                Assert.assertTrue(state.hasActiveFilter());
                Assert.assertTrue(state.hasRfPageFilters());
                final DirectLongList stubs = state.getPageIndexFilterStubs();
                Assert.assertNotNull(stubs);
                Assert.assertTrue(stubs.size() > 0);
                state.prepareMmapSlicing(decoder, reader.getMetadata(), colIndexes);
                Assert.assertFalse(state.prepareMmapBatchSlices(decoder, meta, reader, 0, 0L, 20_000L, 100_000L, 1_000, 2, false, false, false));
                // FilterState::Empty short-circuits before page inspection, leaving total == 0 so the listener does not fire.
                Assert.assertEquals(0L, statsCalls.get());
                Assert.assertNull(state.releaseExecution(null, true));
                Assert.assertEquals(0L, tracker.getUsed());

                // 2) hasStubs = false does not populate rfPageFilterStubs while still evaluating RF page filters cleanly.
                state.open(null, tracker);
                state.setDynamicPageFilters(writerIndexes, colTypes, rfHandles, (idx, pruned, total) -> statsCalls.incrementAndGet(), false);
                state.prepareForPartition(meta, false);
                Assert.assertTrue(state.hasRfPageFilters());
                state.prepareMmapSlicing(decoder, reader.getMetadata(), colIndexes);
                Assert.assertFalse(state.prepareMmapBatchSlices(decoder, meta, reader, 0, 0L, 20_000L, 100_000L, 1_000, 2, false, false, false));
                Assert.assertEquals(0L, statsCalls.get());
                Assert.assertNull(state.releaseExecution(null, true));
                Assert.assertEquals(0L, tracker.getUsed());
            } finally {
                if (rfHandle != 0) {
                    NativeRuntimeFilters.free(rfHandle);
                }
                Unsafe.free(keyDescAddr, NativeRuntimeFilters.KEY_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
            }

            // 3) End-to-end join query builds a Ready RF and fires DynamicPageStatsListener via ParquetFilterState.
            withQueryEngine(QueryEngine.BATCH, () -> {
                final String joinSql = "SELECT /*+ leading(p d) runtime_filter */ count() FROM pq_rf_pages p JOIN pq_rf_dim d ON p.k = d.dk";
                final StringSink sink = new StringSink();
                printSql("EXPLAIN ANALYZE " + joinSql, sink);
                TestUtils.assertContains(sink, "pruned pages ");
                assertQuery(joinSql).noRandomAccess().expectSize().returns("count\n20\n");
            });
        });
    }
}
