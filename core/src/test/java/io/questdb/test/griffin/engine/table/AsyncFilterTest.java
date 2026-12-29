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

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameFilteredMemoryRecord;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.PartitionFrameDecoder;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.orderby.EncodedSortLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.EncodedSortLimitedLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.RecordComparatorCompiler;
import io.questdb.griffin.engine.table.AsyncFilterContext;
import io.questdb.griffin.engine.table.AsyncFilterResources;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncTopKRecordCursorFactory;
import io.questdb.griffin.engine.table.PageFrameRecordCursorImpl;
import io.questdb.griffin.engine.table.PageFrameRowCursorFactory;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

public class AsyncFilterTest extends AbstractCairoTest {
    private static final int CUSTOM_HEADER_LONGS = (int) (PartitionFrameState.HEADER_BYTES / Long.BYTES);
    private static final int NATIVE_FRAME = 2;
    private static final int PARQUET_FRAME = 1;
    private static final int ROWS_PER_DAY = 1_000;

    @Test
    public void testCustomDecodedNativeFrameLateMaterializationAndSelectivityStats() throws Exception {
        assertMemoryLeak(() -> {
            final int rows = 100;
            final long state = allocCustomFrameState(rows, PartitionFrameState.WINDOW_HAS_DELTA);
            final long[] nativeCols = new long[3];
            final long colBytes = (long) rows * Long.BYTES;
            for (int c = 0; c < 3; c++) {
                nativeCols[c] = Unsafe.malloc(colBytes, MemoryTag.NATIVE_DEFAULT);
                for (int r = 0; r < rows; r++) {
                    Unsafe.putLong(nativeCols[c] + (long) r * Long.BYTES, c == 0 ? r + 1 : (c + 1L) * 10_000L + r);
                }
            }
            final DecoderCounters counters = new DecoderCounters();
            final CairoConfiguration customConfig = new DefaultTestCairoConfiguration(root) {
                @Override
                public PartitionFrameDecoder newPartitionFrameDecoder() {
                    return new TrackingCustomDecoder(counters);
                }
            };
            final GenericRecordMetadata metadata = customMetadata();
            final IntHashSet filterColumns = new IntHashSet();
            filterColumns.add(0);
            final LongAtMostFilter filter = new LongAtMostFilter();
            try (
                    PageFrameAddressCache addressCache = new PageFrameAddressCache();
                    PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
                    AsyncFilterContext filterCtx = new AsyncFilterContext(
                            customConfig,
                            new AsyncFilterResources(null, null, null, null, filter, filterColumns, null),
                            0,
                            1,
                            Long.MAX_VALUE,
                            Long.MAX_VALUE
                    )
            ) {
                // Frame 0: custom-decoded NATIVE (state != 0, WINDOW_HAS_DELTA).
                // Frame 1: plain NATIVE (state == 0).
                final CustomNativeFrame[] frames = {
                        new CustomNativeFrame(state, 0, 0, rows, nativeCols, colBytes),
                        new CustomNativeFrame(0, 1, 0, rows, nativeCols, colBytes)
                };
                final CustomNativeFrameCursor frameCursor = new CustomNativeFrameCursor(frames);
                addressCache.of(metadata, frameCursor);
                addressCache.add(0, frameCursor.next());
                addressCache.add(1, frameCursor.next());
                Assert.assertEquals(PartitionFormat.NATIVE, addressCache.getFrameFormat(0));
                Assert.assertTrue(addressCache.isDecodedFrame(0));
                Assert.assertFalse(addressCache.isDecodedFrame(1));
                filterCtx.initMemoryPools(addressCache, null);
                record.of(frameCursor);

                // 1. Selective filter on custom-decoded NATIVE frame uses late materialization:
                //    Pass 1 decodes filter column 0 only, Pass 2 materializes remaining 2 columns for 5 survivors.
                filter.max = 5;
                final PageFrameMemoryRecord out = filterCtx.filter(record, addressCache, -1, 0);
                Assert.assertTrue("expected late-materialized filtered record", out instanceof PageFrameFilteredMemoryRecord);
                Assert.assertEquals(1, counters.decodeSubframeCalls.get());
                Assert.assertEquals(1, counters.lastPrimaryColumnCount.get());
                Assert.assertEquals(1, counters.materializeRemainingCalls.get());
                Assert.assertEquals(2, counters.lastRemainingColumnCount.get());
                Assert.assertEquals(5, counters.lastSurvivorRowCount.get());
                final DirectLongList filteredRows = filterCtx.getFilteredRows(-1);
                Assert.assertEquals(5, filteredRows.size());
                final PageFrameFilteredMemoryRecord filtered = (PageFrameFilteredMemoryRecord) out;
                for (long i = 0; i < 5; i++) {
                    final long row = filteredRows.get(i);
                    filtered.setFilteredRowIndex(row, i);
                    Assert.assertEquals(row + 1, filtered.getLong(0));
                    Assert.assertEquals(20_000L + row, filtered.getLong(1));
                    Assert.assertEquals(30_000L + row, filtered.getTimestamp(2));
                }

                // 2. Selectivity stats adapt on custom-decoded NATIVE frames (frameMemory.getFrameFormat() == NATIVE).
                //    Two 100%-passing frames disable late materialization; plain NATIVE frames leave stats alone;
                //    five 0%-passing custom frames re-enable late materialization.
                filterCtx.getSelectivityStats(-1).clear();
                filterCtx.getMemoryPool(-1).releaseDecodedFrameBuffers();
                counters.reset();
                filter.max = Long.MAX_VALUE;
                filterCtx.filter(record, addressCache, -1, 0);
                filterCtx.getMemoryPool(-1).releaseDecodedFrameBuffers();
                filterCtx.filter(record, addressCache, -1, 0);
                Assert.assertFalse(filterCtx.shouldUseLateMaterialization(-1, true, false));

                // Plain NATIVE frame (frame 1) must not trigger late materialization or alter selectivity stats.
                filter.max = 0;
                for (int i = 0; i < 10; i++) {
                    final PageFrameMemoryRecord nativeOut = filterCtx.filter(record, addressCache, -1, 1);
                    Assert.assertSame(record, nativeOut);
                }
                Assert.assertFalse(filterCtx.shouldUseLateMaterialization(-1, true, false));

                // Third custom-decoded NATIVE frame runs full-frame decode (no materializeRemaining) while disabled.
                filterCtx.getMemoryPool(-1).releaseDecodedFrameBuffers();
                counters.reset();
                filter.max = 5;
                final PageFrameMemoryRecord fullOut = filterCtx.filter(record, addressCache, -1, 0);
                Assert.assertSame(record, fullOut);
                Assert.assertEquals(1, counters.decodeSubframeCalls.get());
                Assert.assertEquals(3, counters.lastPrimaryColumnCount.get());
                Assert.assertEquals(0, counters.materializeRemainingCalls.get());

                // Reset stats to 1.0, then five 0%-passing custom frames drop EMA below 0.2 and re-enable late mat.
                filterCtx.getSelectivityStats(-1).clear();
                filter.max = Long.MAX_VALUE;
                for (int i = 0; i < 2; i++) {
                    filterCtx.getMemoryPool(-1).releaseDecodedFrameBuffers();
                    filterCtx.filter(record, addressCache, -1, 0);
                }
                Assert.assertFalse(filterCtx.shouldUseLateMaterialization(-1, true, false));
                filter.max = 0;
                for (int i = 0; i < 4; i++) {
                    filterCtx.getMemoryPool(-1).releaseDecodedFrameBuffers();
                    filterCtx.filter(record, addressCache, -1, 0);
                }
                Assert.assertFalse(filterCtx.shouldUseLateMaterialization(-1, true, false));
                filterCtx.getMemoryPool(-1).releaseDecodedFrameBuffers();
                filterCtx.filter(record, addressCache, -1, 0);
                Assert.assertTrue(filterCtx.shouldUseLateMaterialization(-1, true, false));
            } finally {
                for (long col : nativeCols) {
                    Unsafe.free(col, colBytes, MemoryTag.NATIVE_DEFAULT);
                }
                Unsafe.free(state, customFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testCustomDecodedNativeFrameParallelFilterTopKAndEncodedSort() throws Exception {
        assertMemoryLeak(() -> {
            final int rows = 100;
            final long state0 = allocCustomFrameState(rows, PartitionFrameState.WINDOW_HAS_DELTA);
            final long state1 = allocCustomFrameState(rows, PartitionFrameState.WINDOW_HAS_DELTA);
            final long[] nativeCols0 = new long[3];
            final long[] nativeCols1 = new long[3];
            final long colBytes = (long) rows * Long.BYTES;
            for (int c = 0; c < 3; c++) {
                nativeCols0[c] = Unsafe.malloc(colBytes, MemoryTag.NATIVE_DEFAULT);
                nativeCols1[c] = Unsafe.malloc(colBytes, MemoryTag.NATIVE_DEFAULT);
                for (int r = 0; r < rows; r++) {
                    Unsafe.putLong(nativeCols0[c] + (long) r * Long.BYTES, c == 0 ? r + 1 : (c + 1L) * 10_000L + r);
                    Unsafe.putLong(nativeCols1[c] + (long) r * Long.BYTES, c == 0 ? rows + r + 1 : (c + 1L) * 10_000L + rows + r);
                }
            }
            final DecoderCounters counters = new DecoderCounters();
            // Cache fits 1 full 3-column 100-row frame (2_400 B), not 2 (4_800 B), so scanning frame 1
            // evicts frame 0 and exercises row-filtered re-decode during EncodedSort / AsyncTopK emit.
            final CairoConfiguration customConfig = new DefaultTestCairoConfiguration(root) {
                @Override
                public long getSqlParquetCacheMemorySize() {
                    return 3_000L;
                }

                @Override
                public PartitionFrameDecoder newPartitionFrameDecoder() {
                    return new TrackingCustomDecoder(counters);
                }
            };
            final GenericRecordMetadata metadata = customMetadata();
            final ListColumnFilter sortByBDesc = new ListColumnFilter();
            sortByBDesc.add(-2); // column index 1 (b), descending
            final ListColumnFilter sortByBAsc = new ListColumnFilter();
            sortByBAsc.add(2); // column index 1 (b), ascending

            try {
                // 1. AsyncFilteredRecordCursorFactory + EncodedSortLightRecordCursorFactory:
                //    - AsyncFilteredRecordCursorFactory checks task.isDecodedFrame() -> late materializes
                //      filter col (0) then sort-key col (1) via setParentUsedColumns.
                //    - EncodedSortLightRecordCursor.copyParquetRowIdsTo() checks addressCache.isDecodedFrame()
                //      -> emit re-decodes surviving rows with decodeFilteredSubframe().
                {
                    counters.reset();
                    final IntHashSet filterCols = new IntHashSet();
                    filterCols.add(0);
                    final LongAtMostFilter ownerFilter = new LongAtMostFilter();
                    ownerFilter.max = 5;
                    final ObjList<Function> workerFilters = new ObjList<>(1);
                    final LongAtMostFilter workerFilter = new LongAtMostFilter();
                    workerFilter.max = 5;
                    workerFilters.add(workerFilter);
                    final CustomNativeFrame[] frames = {
                            new CustomNativeFrame(state0, 0, 0, rows, nativeCols0, colBytes)
                    };
                    final CustomPageFrameCursorFactory baseFactory = new CustomPageFrameCursorFactory(
                            customConfig, metadata, new CustomNativeFrameCursor(frames)
                    );
                    final AsyncFilteredRecordCursorFactory filterFactory = new AsyncFilteredRecordCursorFactory(
                            engine,
                            customConfig,
                            engine.getMessageBus(),
                            baseFactory,
                            ownerFilter,
                            filterCols,
                            () -> new PageFrameReduceTask(customConfig, MemoryTag.NATIVE_SQL_COMPILER),
                            workerFilters,
                            null,
                            0,
                            1,
                            false,
                            null
                    );
                    try (EncodedSortLightRecordCursorFactory sortFactory = new EncodedSortLightRecordCursorFactory(
                            customConfig, metadata, filterFactory, sortByBDesc
                    );
                         RecordCursor cursor = sortFactory.getCursor(sqlExecutionContext)) {
                        final Record rec = cursor.getRecord();
                        int count = 0;
                        long expectedRow = 4;
                        while (cursor.hasNext()) {
                            Assert.assertEquals(expectedRow + 1, rec.getLong(0));
                            Assert.assertEquals(20_000L + expectedRow, rec.getLong(1));
                            Assert.assertEquals(30_000L + expectedRow, rec.getTimestamp(2));
                            expectedRow--;
                            count++;
                        }
                        Assert.assertEquals(5, count);
                        Assert.assertEquals("AsyncFiltered must late-materialize custom-decoded NATIVE frame", 1, counters.materializeRemainingCalls.get());
                        Assert.assertEquals("setParentUsedColumns must limit remaining decode to sort key column", 1, counters.lastRemainingColumnCount.get());
                        Assert.assertEquals("EncodedSortLight must trigger row-filtered decode on emit", 1, counters.decodeFilteredCalls.get());
                    }
                }

                // 2. EncodedSortLimitedLightRecordCursorFactory (LIMIT 3 over 2 custom-decoded NATIVE frames):
                //    Build scans frame 0 then frame 1 (evicting frame 0); emit re-decodes frame 0 via
                //    decodeFilteredSubframe() because EncodedSortLimitedLightRecordCursor.copyParquetRowIdsTo()
                //    recognizes custom-decoded NATIVE frames.
                {
                    counters.reset();
                    final CustomNativeFrame[] frames = {
                            new CustomNativeFrame(state0, 0, 0, rows, nativeCols0, colBytes),
                            new CustomNativeFrame(state1, 1, 0, rows, nativeCols1, colBytes)
                    };
                    final CustomPageFrameCursorFactory baseFactory = new CustomPageFrameCursorFactory(
                            customConfig, metadata, new CustomNativeFrameCursor(frames)
                    );
                    try (EncodedSortLimitedLightRecordCursorFactory limitedSortFactory = new EncodedSortLimitedLightRecordCursorFactory(
                            customConfig,
                            metadata,
                            baseFactory,
                            new LimitBounds(LongConstant.newInstance(3), null, 0),
                            sortByBAsc,
                            -1,
                            false,
                            null,
                            customConfig.getSqlSortLightValueMaxBytes()
                    );
                         RecordCursor cursor = limitedSortFactory.getCursor(sqlExecutionContext)) {
                        final Record rec = cursor.getRecord();
                        int count = 0;
                        while (cursor.hasNext()) {
                            Assert.assertEquals(count + 1, rec.getLong(0));
                            Assert.assertEquals(20_000L + count, rec.getLong(1));
                            Assert.assertEquals(30_000L + count, rec.getTimestamp(2));
                            count++;
                        }
                        Assert.assertEquals(3, count);
                        Assert.assertEquals("EncodedSortLimitedLight must trigger row-filtered decode on emit", 1, counters.decodeFilteredCalls.get());
                        Assert.assertEquals(3, counters.lastSurvivorRowCount.get());
                    }
                }

                // 3. AsyncTopKRecordCursorFactory + AsyncTopKRecordCursor (filtered top-3 over 2 custom-decoded NATIVE frames):
                //    - AsyncTopKRecordCursorFactory uses late materialization on custom-decoded NATIVE frames.
                //    - AsyncTopKRecordCursor.copyParquetRowIdsTo() triggers decodeFilteredSubframe() for the top-3 rows.
                {
                    counters.reset();
                    final IntHashSet filterCols = new IntHashSet();
                    filterCols.add(0);
                    final LongAtMostFilter ownerFilter = new LongAtMostFilter();
                    ownerFilter.max = 10;
                    final ObjList<Function> workerFilters = new ObjList<>(1);
                    final LongAtMostFilter workerFilter = new LongAtMostFilter();
                    workerFilter.max = 10;
                    workerFilters.add(workerFilter);
                    final CustomNativeFrame[] frames = {
                            new CustomNativeFrame(state0, 0, 0, rows, nativeCols0, colBytes),
                            new CustomNativeFrame(state1, 1, 0, rows, nativeCols1, colBytes)
                    };
                    final CustomPageFrameCursorFactory baseFactory = new CustomPageFrameCursorFactory(
                            customConfig, metadata, new CustomNativeFrameCursor(frames)
                    );
                    final RecordComparatorCompiler compiler = new RecordComparatorCompiler(new BytecodeAssembler());
                    try (AsyncTopKRecordCursorFactory topKFactory = new AsyncTopKRecordCursorFactory(
                            engine,
                            customConfig,
                            engine.getMessageBus(),
                            metadata,
                            baseFactory,
                            new AsyncFilterResources(null, null, null, null, ownerFilter, filterCols, workerFilters),
                            compiler,
                            sortByBAsc,
                            metadata,
                            3,
                            1
                    );
                         RecordCursor cursor = topKFactory.getCursor(sqlExecutionContext)) {
                        final Record rec = cursor.getRecord();
                        int count = 0;
                        while (cursor.hasNext()) {
                            Assert.assertEquals(count + 1, rec.getLong(0));
                            Assert.assertEquals(20_000L + count, rec.getLong(1));
                            Assert.assertEquals(30_000L + count, rec.getTimestamp(2));
                            count++;
                        }
                        Assert.assertEquals(3, count);
                        Assert.assertTrue("AsyncTopK must late-materialize custom-decoded NATIVE frames", counters.materializeRemainingCalls.get() >= 1);
                        Assert.assertEquals("AsyncTopKRecordCursor must trigger row-filtered decode on emit", 1, counters.decodeFilteredCalls.get());
                        Assert.assertEquals(3, counters.lastSurvivorRowCount.get());
                    }
                }
            } finally {
                for (long col : nativeCols0) {
                    Unsafe.free(col, colBytes, MemoryTag.NATIVE_DEFAULT);
                }
                for (long col : nativeCols1) {
                    Unsafe.free(col, colBytes, MemoryTag.NATIVE_DEFAULT);
                }
                Unsafe.free(state0, customFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(state1, customFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testFilterFrameKeepsPassingRowsAndSamplesParquetFramesOnly() throws Exception {
        assertMemoryLeak(() -> {
            // three days of 1_000 rows, a = 1..3_000, the first two days in Parquet
            execute("CREATE TABLE t (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT x::INT, timestamp_sequence('2024-01-01', 86_400_000_000L / " + ROWS_PER_DAY + ") FROM long_sequence(3_000)");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
            final AtMostFilter filter = new AtMostFilter();
            final IntHashSet filterColumns = new IntHashSet();
            filterColumns.add(0);
            try (
                    RecordCursorFactory factory = select("t");
                    PageFrameCursor frameCursor = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                    PageFrameAddressCache addressCache = new PageFrameAddressCache();
                    PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
                    AsyncFilterContext filterCtx = new AsyncFilterContext(
                            configuration,
                            new AsyncFilterResources(null, null, null, null, filter, filterColumns, null),
                            0,
                            0,
                            Long.MAX_VALUE,
                            Long.MAX_VALUE
                    )
            ) {
                addressCache.of(factory.getMetadata(), frameCursor);
                int frameCount = 0;
                PageFrame frame;
                while ((frame = frameCursor.next()) != null) {
                    addressCache.add(frameCount++, frame);
                }
                Assert.assertEquals(3, frameCount);
                Assert.assertEquals(PartitionFormat.PARQUET, addressCache.getFrameFormat(PARQUET_FRAME));
                Assert.assertEquals(PartitionFormat.NATIVE, addressCache.getFrameFormat(NATIVE_FRAME));
                filterCtx.initMemoryPools(addressCache, null);
                record.of(frameCursor);

                // a <= 1_500 keeps the first 500 rows of the second day, a <= 2_100 the first 100 of the third
                filter.max = 1_500;
                assertFilteredRows(filterCtx, record, addressCache, PARQUET_FRAME, 500);
                filter.max = 2_100;
                assertFilteredRows(filterCtx, record, addressCache, NATIVE_FRAME, 100);

                // two Parquet frames where every row passes settle the selectivity at 1
                filterCtx.getSelectivityStats(-1).clear();
                filter.max = Integer.MAX_VALUE;
                assertFilteredRows(filterCtx, record, addressCache, PARQUET_FRAME, ROWS_PER_DAY);
                assertFilteredRows(filterCtx, record, addressCache, PARQUET_FRAME, ROWS_PER_DAY);
                Assert.assertFalse(filterCtx.shouldUseLateMaterialization(-1, true, false));

                // a native frame leaves the statistics alone, however few of its rows pass
                filter.max = 0;
                for (int i = 0; i < 10; i++) {
                    assertFilteredRows(filterCtx, record, addressCache, NATIVE_FRAME, 0);
                }
                Assert.assertFalse(filterCtx.shouldUseLateMaterialization(-1, true, false));

                // a Parquet frame without a passing row counts as selectivity 0: the average falls to 0.7^4 = 0.24
                // after four of them, still above the 0.2 threshold, and to 0.7^5 = 0.17 after the fifth
                for (int i = 0; i < 4; i++) {
                    assertFilteredRows(filterCtx, record, addressCache, PARQUET_FRAME, 0);
                }
                Assert.assertFalse(filterCtx.shouldUseLateMaterialization(-1, true, false));
                assertFilteredRows(filterCtx, record, addressCache, PARQUET_FRAME, 0);
                Assert.assertTrue(filterCtx.shouldUseLateMaterialization(-1, true, false));
            }
        });
    }

    private static long allocCustomFrameState(long rows, long flags) {
        final long addr = Unsafe.malloc(customFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
        final long summaries = addr + CUSTOM_HEADER_LONGS * Long.BYTES;
        Unsafe.getUnsafe().putLong(addr, summaries);
        Unsafe.getUnsafe().putLong(addr + Long.BYTES, 1);
        Unsafe.getUnsafe().putLong(addr + 2 * Long.BYTES, rows);
        Unsafe.getUnsafe().putLong(addr + 3 * Long.BYTES, 1);
        Unsafe.getUnsafe().putLong(addr + 4 * Long.BYTES, rows);
        Unsafe.getUnsafe().putLong(addr + 5 * Long.BYTES, rows);
        for (int cell = 6; cell < CUSTOM_HEADER_LONGS; cell++) {
            Unsafe.getUnsafe().putLong(addr + cell * Long.BYTES, 0);
        }
        Unsafe.getUnsafe().putLong(summaries, rows);
        Unsafe.getUnsafe().putLong(summaries + Long.BYTES, 0);
        Unsafe.getUnsafe().putLong(summaries + 2 * Long.BYTES, rows);
        Unsafe.getUnsafe().putLong(summaries + 3 * Long.BYTES, flags);
        return addr;
    }

    private static long customFrameStateBytes() {
        return (CUSTOM_HEADER_LONGS + PartitionFrameState.SUMMARY_LONGS) * Long.BYTES;
    }

    private static GenericRecordMetadata customMetadata() {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.LONG));
        metadata.add(new TableColumnMetadata("b", ColumnType.LONG));
        metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
        metadata.setTimestampIndex(2);
        return metadata;
    }

    private static void assertFilteredRows(
            AsyncFilterContext filterCtx,
            PageFrameMemoryRecord record,
            PageFrameAddressCache addressCache,
            int frameIndex,
            long expectedRowCount
    ) {
        final PageFrameMemory frameMemory = filterCtx.getMemoryPool(-1).navigateTo(frameIndex);
        record.init(frameMemory);
        final long frameRowCount = addressCache.getFrameSize(frameIndex);
        Assert.assertEquals(ROWS_PER_DAY, frameRowCount);
        Assert.assertEquals(expectedRowCount, filterCtx.filterFrame(-1, frameMemory, record, addressCache, frameRowCount));
        final DirectLongList rows = filterCtx.getFilteredRows(-1);
        Assert.assertEquals(expectedRowCount, rows.size());
        for (long i = 0; i < expectedRowCount; i++) {
            Assert.assertEquals(i, rows.get(i));
        }
    }

    private static class AtMostFilter extends BooleanFunction {
        private int max;

        @Override
        public boolean getBool(Record rec) {
            return rec.getInt(0) <= max;
        }
    }

    private static final class CustomNativeFrame implements PageFrame {
        private final long[] colAddrs;
        private final long colSize;
        private final long partitionHi;
        private final int partitionIndex;
        private final long partitionLo;
        private final long state;

        private CustomNativeFrame(long state, int partitionIndex, long partitionLo, long partitionHi, long[] colAddrs, long colSize) {
            this.state = state;
            this.partitionIndex = partitionIndex;
            this.partitionLo = partitionLo;
            this.partitionHi = partitionHi;
            this.colAddrs = colAddrs;
            this.colSize = colSize;
        }

        @Override
        public long getAuxPageAddress(int columnIndex) {
            return 0;
        }

        @Override
        public long getAuxPageSize(int columnIndex) {
            return 0;
        }

        @Override
        public int getColumnCount() {
            return colAddrs.length;
        }

        @Override
        public long getDesignatedTimestampPageAddress() {
            return colAddrs[2];
        }

        @Override
        public long getDesignatedTimestampPageSize() {
            return colSize;
        }

        @Override
        public byte getFormat() {
            return PartitionFormat.NATIVE;
        }

        @Override
        public IndexReader getIndexReader(int columnIndex, int direction) {
            return null;
        }

        @Override
        public long getPageAddress(int columnIndex) {
            return colAddrs[columnIndex];
        }

        @Override
        public long getPageSize(int columnIndex) {
            return colSize;
        }

        @Override
        public int getParquetRowGroup() {
            return 0;
        }

        @Override
        public int getParquetRowGroupHi() {
            return (int) partitionHi;
        }

        @Override
        public int getParquetRowGroupLo() {
            return (int) partitionLo;
        }

        @Override
        public long getPartitionFrameState() {
            return state;
        }

        @Override
        public long getPartitionHi() {
            return partitionHi;
        }

        @Override
        public int getPartitionIndex() {
            return partitionIndex;
        }

        @Override
        public long getPartitionLo() {
            return partitionLo;
        }
    }

    private static final class CustomNativeFrameCursor implements PageFrameCursor {
        private final ColumnMapping columnMapping = new ColumnMapping();
        private final CustomNativeFrame[] frames;
        private int index;

        private CustomNativeFrameCursor(CustomNativeFrame[] frames) {
            this.frames = frames;
            for (int c = 0; c < 3; c++) {
                columnMapping.addColumn(c, c, c);
            }
            columnMapping.setTimestamp(2, 2, ColumnType.TIMESTAMP);
        }

        @Override
        public void calculateSize(RecordCursor.Counter counter) {
        }

        @Override
        public void close() {
        }

        @Override
        public ColumnMapping getColumnMapping() {
            return columnMapping;
        }

        @Override
        public long getRemainingRowsInInterval() {
            return 0;
        }

        @Override
        public StaticSymbolTable getSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public boolean hasCustomFrames() {
            return true;
        }

        @Override
        public boolean isExternal() {
            return false;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public @Nullable PageFrame next(long skipTarget) {
            return index < frames.length ? frames[index++] : null;
        }

        @Override
        public long size() {
            return -1;
        }

        @Override
        public boolean supportsSizeCalculation() {
            return false;
        }

        @Override
        public void toTop() {
            index = 0;
        }
    }

    private static final class CustomPageFrameCursorFactory extends AbstractRecordCursorFactory {
        private final CairoConfiguration customConfig;
        private final CustomNativeFrameCursor pageFrameCursor;
        private PageFrameRecordCursorImpl cursor;

        private CustomPageFrameCursorFactory(
                CairoConfiguration customConfig,
                RecordMetadata metadata,
                CustomNativeFrameCursor pageFrameCursor
        ) {
            super(metadata);
            this.customConfig = customConfig;
            this.pageFrameCursor = pageFrameCursor;
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
            if (cursor == null) {
                cursor = new PageFrameRecordCursorImpl(
                        customConfig,
                        getMetadata(),
                        new PageFrameRowCursorFactory(PartitionFrameCursorFactory.ORDER_ASC),
                        true,
                        null
                );
            }
            pageFrameCursor.toTop();
            cursor.of(pageFrameCursor, executionContext);
            return cursor;
        }

        @Override
        public PageFrameCursor getPageFrameCursor(SqlExecutionContext executionContext, int order) {
            pageFrameCursor.toTop();
            return pageFrameCursor;
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return true;
        }

        @Override
        public boolean supportsPageFrameCursor() {
            return true;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.type("CustomNativeFrameScan");
        }

        @Override
        protected void _close() {
            if (cursor != null) {
                cursor.close();
                cursor = null;
            }
        }
    }

    private static final class DecoderCounters {
        final AtomicInteger decodeFilteredCalls = new AtomicInteger();
        final AtomicInteger decodeSubframeCalls = new AtomicInteger();
        final AtomicInteger lastPrimaryColumnCount = new AtomicInteger(-1);
        final AtomicInteger lastRemainingColumnCount = new AtomicInteger(-1);
        final AtomicInteger lastSurvivorRowCount = new AtomicInteger(-1);
        final AtomicInteger materializeRemainingCalls = new AtomicInteger();

        void reset() {
            decodeFilteredCalls.set(0);
            decodeSubframeCalls.set(0);
            lastPrimaryColumnCount.set(-1);
            lastRemainingColumnCount.set(-1);
            lastSurvivorRowCount.set(-1);
            materializeRemainingCalls.set(0);
        }
    }

    private static final class LongAtMostFilter extends BooleanFunction {
        private long max;

        @Override
        public boolean getBool(Record rec) {
            return rec.getLong(0) <= max;
        }
    }

    private static final class TrackingCustomDecoder implements PartitionFrameDecoder {
        private final DecoderCounters counters;
        private final DirectLongList ownedBufAddrs = new DirectLongList(8, MemoryTag.NATIVE_DEFAULT);
        private final DirectLongList ownedBufSizes = new DirectLongList(8, MemoryTag.NATIVE_DEFAULT);
        private final DirectIntList primaryColIds = new DirectIntList(8, MemoryTag.NATIVE_DEFAULT);
        private final DirectLongList viewBuf = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
        private long[] baseColAddrs = new long[3];
        private long nextResource = 1;

        private TrackingCustomDecoder(DecoderCounters counters) {
            this.counters = counters;
        }

        @Override
        public void bind(long state) {
            if (viewBuf.getAddress() == 0) {
                viewBuf.reopen();
            }
            if (primaryColIds.getAddress() == 0) {
                primaryColIds.reopen();
            }
            if (ownedBufAddrs.getAddress() == 0) {
                ownedBufAddrs.reopen();
                ownedBufSizes.reopen();
            }
        }

        @Override
        public void close() {
            freeOwnedBuffers();
            viewBuf.close();
            primaryColIds.close();
            ownedBufAddrs.close();
            ownedBufSizes.close();
        }

        @Override
        public long decodeFilteredSubframe(
                RowGroupBuffers buffers,
                int columnOffset,
                long rowLo,
                long rowHi,
                long survivorRowsAddress,
                long survivorRowCount,
                boolean fillNulls
        ) {
            counters.decodeFilteredCalls.incrementAndGet();
            counters.lastSurvivorRowCount.set((int) survivorRowCount);
            final int count = Math.toIntExact(rowHi - rowLo);
            final int cols = (int) primaryColIds.size();
            if (cols > 0) {
                viewBuf.clear();
                final int outRows = fillNulls ? count : Math.toIntExact(survivorRowCount);
                final long bytes = (long) outRows * Long.BYTES;
                for (int c = 0; c < cols; c++) {
                    final int colId = primaryColIds.get(c);
                    final long buf = allocOwned(bytes);
                    if (fillNulls) {
                        for (int r = 0; r < outRows; r++) {
                            Unsafe.putLong(buf + (long) r * Long.BYTES, Numbers.LONG_NULL);
                        }
                        for (long s = 0; s < survivorRowCount; s++) {
                            final int row = (int) Unsafe.getLong(survivorRowsAddress + s * Long.BYTES);
                            Unsafe.putLong(buf + (long) row * Long.BYTES, Unsafe.getLong(baseColAddrs[colId] + (rowLo + row) * Long.BYTES));
                        }
                    } else {
                        for (long s = 0; s < survivorRowCount; s++) {
                            final int row = (int) Unsafe.getLong(survivorRowsAddress + s * Long.BYTES);
                            Unsafe.putLong(buf + s * Long.BYTES, Unsafe.getLong(baseColAddrs[colId] + (rowLo + row) * Long.BYTES));
                        }
                    }
                    viewBuf.add(buf);
                    viewBuf.add(bytes);
                    viewBuf.add(0);
                    viewBuf.add(0);
                }
                buffers.installExternalColumnViews(columnOffset, viewBuf.getAddress(), cols);
            }
            return nextResource++;
        }

        @Override
        public long decodeSubframe(RowGroupBuffers buffers, long rowLo, long rowHi) {
            counters.decodeSubframeCalls.incrementAndGet();
            final int count = Math.toIntExact(rowHi - rowLo);
            final int cols = (int) primaryColIds.size();
            if (cols > 0) {
                viewBuf.clear();
                final long bytes = (long) count * Long.BYTES;
                for (int c = 0; c < cols; c++) {
                    final int colId = primaryColIds.get(c);
                    final long buf = allocOwned(bytes);
                    for (int r = 0; r < count; r++) {
                        Unsafe.putLong(buf + (long) r * Long.BYTES, Unsafe.getLong(baseColAddrs[colId] + (rowLo + r) * Long.BYTES));
                    }
                    viewBuf.add(buf);
                    viewBuf.add(bytes);
                    viewBuf.add(0);
                    viewBuf.add(0);
                }
                buffers.installExternalColumnViews(0, viewBuf.getAddress(), cols);
            }
            return nextResource++;
        }

        @Override
        public long decodedRowCount(long resource) {
            return -1;
        }

        @Override
        public long materializeRemaining(
                RowGroupBuffers buffers,
                int columnOffset,
                DirectIntList columns,
                long rowLo,
                long rowHi,
                long survivorRowsAddress,
                long survivorRowCount,
                boolean fillNulls
        ) {
            counters.materializeRemainingCalls.incrementAndGet();
            final int cols = (int) (columns.size() / 2);
            counters.lastRemainingColumnCount.set(cols);
            counters.lastSurvivorRowCount.set((int) survivorRowCount);
            if (cols > 0) {
                viewBuf.clear();
                final int outRows = fillNulls ? Math.toIntExact(rowHi - rowLo) : Math.toIntExact(survivorRowCount);
                final long bytes = (long) outRows * Long.BYTES;
                for (int c = 0; c < cols; c++) {
                    final int colId = columns.get(2L * c);
                    final long buf = allocOwned(bytes);
                    if (fillNulls) {
                        for (int r = 0; r < outRows; r++) {
                            Unsafe.putLong(buf + (long) r * Long.BYTES, Numbers.LONG_NULL);
                        }
                        for (long s = 0; s < survivorRowCount; s++) {
                            final int row = (int) Unsafe.getLong(survivorRowsAddress + s * Long.BYTES);
                            Unsafe.putLong(buf + (long) row * Long.BYTES, Unsafe.getLong(baseColAddrs[colId] + (rowLo + row) * Long.BYTES));
                        }
                    } else {
                        for (long s = 0; s < survivorRowCount; s++) {
                            final int row = (int) Unsafe.getLong(survivorRowsAddress + s * Long.BYTES);
                            Unsafe.putLong(buf + s * Long.BYTES, Unsafe.getLong(baseColAddrs[colId] + (rowLo + row) * Long.BYTES));
                        }
                    }
                    viewBuf.add(buf);
                    viewBuf.add(bytes);
                    viewBuf.add(0);
                    viewBuf.add(0);
                }
                buffers.installExternalColumnViews(columnOffset, viewBuf.getAddress(), cols);
            }
            return nextResource++;
        }

        @Override
        public void prepareWindow(
                int windowIndex,
                DirectIntList projectionPairs,
                int primaryColumnCount,
                long baseViewsAddress,
                int baseViewCount,
                long baseDedupSortVersion,
                long memoryTrackerAddress
        ) {
            counters.lastPrimaryColumnCount.set(primaryColumnCount);
            primaryColIds.clear();
            for (int c = 0; c < primaryColumnCount; c++) {
                primaryColIds.add(projectionPairs.get(2L * c));
            }
            baseColAddrs = new long[3];
            for (int v = 0; v < baseViewCount; v++) {
                final long off = baseViewsAddress + (long) v * 7 * Long.BYTES;
                final int colId = (int) Unsafe.getLong(off);
                if (colId >= 0 && colId < baseColAddrs.length) {
                    baseColAddrs[colId] = Unsafe.getLong(off + 2 * Long.BYTES);
                }
            }
        }

        @Override
        public void releaseDecodeResource(long resource) {
        }

        @Override
        public void releaseWindow() {
        }

        private long allocOwned(long bytes) {
            if (bytes == 0) {
                return 0;
            }
            final long buf = Unsafe.malloc(bytes, MemoryTag.NATIVE_DEFAULT);
            ownedBufAddrs.add(buf);
            ownedBufSizes.add(bytes);
            return buf;
        }

        private void freeOwnedBuffers() {
            for (long i = 0, n = ownedBufAddrs.size(); i < n; i++) {
                Unsafe.free(ownedBufAddrs.get(i), ownedBufSizes.get(i), MemoryTag.NATIVE_DEFAULT);
            }
            ownedBufAddrs.clear();
            ownedBufSizes.clear();
        }
    }
}
