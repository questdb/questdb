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

package io.questdb.test.griffin.engine.table.parquet;

import io.questdb.cairo.CairoException;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class RowGroupBuffersTest extends AbstractCairoTest {

    @Test
    public void testInstallExternalColumnViewsOutOfMemory() throws Exception {
        assertMemoryLeak(() -> {
            final long dataSize = 64;
            final long data = Unsafe.malloc(dataSize, MemoryTag.NATIVE_DEFAULT);
            try (
                    RowGroupBuffers rowGroupBuffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    DirectLongList views = new DirectLongList(4, MemoryTag.NATIVE_DEFAULT)
            ) {
                // one fixed-size column: data pointer, data size, no aux vector
                views.add(data);
                views.add(dataSize);
                views.add(0);
                views.add(0);

                try {
                    // the buffers hold no column yet, so installing a view allocates its slot
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed());
                    rowGroupBuffers.installExternalColumnViews(0, views.getAddress(), 1);
                    Assert.fail("Expected CairoException for out of memory");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "global memory limit exceeded when allocating");
                    // callers tell a breached memory limit from a broken view by this flag
                    Assert.assertTrue(e.isOutOfMemory());
                } finally {
                    // Reset to allow allocs again
                    Unsafe.setRssMemLimit(0);
                }

                // the failed call left the buffers usable
                rowGroupBuffers.installExternalColumnViews(0, views.getAddress(), 1);
                Assert.assertEquals(data, rowGroupBuffers.getChunkDataPtr(0));
                Assert.assertEquals(dataSize, rowGroupBuffers.getChunkDataSize(0));
                Assert.assertEquals(0, rowGroupBuffers.getChunkAuxPtr(0));
                Assert.assertEquals(0, rowGroupBuffers.getChunkAuxSize(0));
            } finally {
                Unsafe.free(data, dataSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }
}
