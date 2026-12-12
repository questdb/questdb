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

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.engine.table.AsyncFilterUtils;
import io.questdb.jit.CompiledFilter;
import io.questdb.std.DirectLongList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class AsyncFilterUtilsTest extends AbstractCairoTest {

    @Test
    public void testApplyCompiledFilterGrowsRowIdsByDoublingUpToLargestFrame() throws Exception {
        // applyCompiledFilter() grows a caller's row-id list that cannot hold the frame to the larger of the frame's
        // rows and twice its capacity, capped at the largest frame of the scan, and frees the old block instead of
        // calling realloc(). Each daily partition is one page frame, of 300, 500, 1_300, 1_400, 2_000 and 1_000 rows,
        // so the largest frame is not the last.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE growing_frames AS (
                        SELECT
                            x v,
                            ((CASE WHEN x <= 300 THEN 0 WHEN x <= 800 THEN 1 WHEN x <= 2_100 THEN 2
                                   WHEN x <= 3_500 THEN 3 WHEN x <= 5_500 THEN 4 ELSE 5 END)
                                * 86_400_000_000L + x)::TIMESTAMP ts
                        FROM long_sequence(6_500)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            // Per scan: the initial capacity of the row-id list, then the rows of each frame, the largest frame of the
            // scan and the list capacity after each frame. Capacity 0 is a closed list. The last scan reuses the
            // address cache of two larger ones, so its own largest frame must cap the list.
            final String[] scans = {"growing_frames", "growing_frames", "growing_frames WHERE ts < '1970-01-05'"};
            final int[] initialCapacities = {256, 0, 256};
            final String[] expectedFrameRows = {"[300,500,1300,1400,2000,1000]", "[300,500,1300,1400,2000,1000]", "[300,500,1300,1400]"};
            final long[] expectedMaxFrameRowCounts = {2_000, 2_000, 1_400};
            final String[] expectedCapacities = {"[512,512,1300,2000,2000,2000]", "[300,600,1300,2000,2000,2000]", "[512,512,1300,1400]"};
            final ObjList<Function> bindVarFunctions = new ObjList<>();
            try (
                    CompiledFilter compiledFilter = new AllRowsMatchCompiledFilter();
                    PageFrameAddressCache addressCache = new PageFrameAddressCache();
                    PageFrameMemoryPool frameMemoryPool = new PageFrameMemoryPool(configuration);
                    DirectLongList dataAddresses = new DirectLongList(configuration.getPageFrameReduceColumnListCapacity(), MemoryTag.NATIVE_OFFLOAD);
                    DirectLongList auxAddresses = new DirectLongList(configuration.getPageFrameReduceColumnListCapacity(), MemoryTag.NATIVE_OFFLOAD);
                    MemoryCARW bindVarMemory = Vm.getCARWInstance(
                            configuration.getSqlJitBindVarsMemoryPageSize(),
                            configuration.getSqlJitBindVarsMemoryMaxPages(),
                            MemoryTag.NATIVE_JIT
                    )
            ) {
                for (int i = 0; i < scans.length; i++) {
                    final String scanDescription = scans[i] + " from capacity " + initialCapacities[i];
                    try (
                            RecordCursorFactory scan = select(scans[i]);
                            PageFrameCursor frameCursor = scan.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                            DirectLongList filteredRows = new DirectLongList(initialCapacities[i], MemoryTag.NATIVE_OFFLOAD)
                    ) {
                        addressCache.of(scan.getMetadata(), frameCursor);
                        int frameCount = 0;
                        PageFrame frame;
                        while ((frame = frameCursor.next()) != null) {
                            addressCache.add(frameCount++, frame);
                        }
                        frameMemoryPool.of(addressCache);
                        final LongList frameRows = new LongList();
                        final LongList capacities = new LongList();
                        final LongList matchingRows = new LongList();
                        long reallocCount = 0;
                        for (int frameIndex = 0; frameIndex < frameCount; frameIndex++) {
                            final PageFrameMemory frameMemory = frameMemoryPool.navigateTo(frameIndex);
                            final long reallocCountBefore = Unsafe.getReallocCount();
                            AsyncFilterUtils.applyCompiledFilter(
                                    compiledFilter,
                                    bindVarMemory,
                                    bindVarFunctions,
                                    frameMemory,
                                    addressCache,
                                    dataAddresses,
                                    auxAddresses,
                                    filteredRows,
                                    frameMemory.getRowCount()
                            );
                            reallocCount += Unsafe.getReallocCount() - reallocCountBefore;
                            frameRows.add(frameMemory.getRowCount());
                            capacities.add(filteredRows.getCapacity());
                            matchingRows.add(filteredRows.size());
                        }
                        Assert.assertEquals(scanDescription, expectedFrameRows[i], frameRows.toString());
                        Assert.assertEquals(scanDescription, expectedMaxFrameRowCounts[i], addressCache.getMaxFrameRowCount());
                        Assert.assertEquals(scanDescription, expectedCapacities[i], capacities.toString());
                        Assert.assertEquals(scanDescription + ", matching rows", expectedFrameRows[i], matchingRows.toString());
                        Assert.assertEquals(scanDescription + ", realloc() calls", 0, reallocCount);
                    }
                }
            }
        });
    }

    // Stands in for the JIT and reports every row of the frame as a match. It writes no row ids, so a list too small
    // for the frame fails the assertion in DirectLongList.setPos() instead of corrupting the native heap.
    private static class AllRowsMatchCompiledFilter extends CompiledFilter {
        @Override
        public long call(
                long dataAddress,
                long dataSize,
                long varSizeAuxAddress,
                long varsAddress,
                long varsSize,
                long filteredRowsAddress,
                long rowsCount
        ) {
            return rowsCount;
        }
    }
}
