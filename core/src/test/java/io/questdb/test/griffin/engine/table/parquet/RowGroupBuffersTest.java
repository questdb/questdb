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
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.PerQueryMemoryTrackerProvider;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class RowGroupBuffersTest extends AbstractCairoTest {
    @Test
    public void testExternalViewsGlobalLimitAndRetry() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    DirectLongList data = new DirectLongList(2, MemoryTag.NATIVE_DEFAULT);
                    DirectLongList views = new DirectLongList(4, MemoryTag.NATIVE_DEFAULT);
                    RowGroupBuffers buffers = new RowGroupBuffers(MemoryTag.NATIVE_DEFAULT)
            ) {
                prepareViews(data, views);
                final long savedLimit = Unsafe.getRssMemLimit();
                Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 1);
                try {
                    assertOom(buffers, 0, views, "global RSS memory limit exceeded");
                } finally {
                    Unsafe.setRssMemLimit(savedLimit);
                }
                buffers.installExternalColumnViews(0, views.getAddress(), 1);
                assertView(buffers, 0, data);
            }
        });
    }

    @Test
    public void testExternalViewsGrowthOomPreservesExistingViewAndRetries() throws Exception {
        assertMemoryLeak(() -> {
            final long initialBytes = measureInitialAllocation();
            final long limit = initialBytes * 8;
            try (
                    DirectLongList data = new DirectLongList(2, MemoryTag.NATIVE_DEFAULT);
                    DirectLongList views = new DirectLongList(4, MemoryTag.NATIVE_DEFAULT);
                    PerQueryMemoryTrackerProvider provider = newProvider(limit);
                    MemoryTracker tracker = provider.acquire(AllowAllSecurityContext.INSTANCE, 1, MemoryTrackerWorkload.QUERY)
            ) {
                prepareViews(data, views);
                try (RowGroupBuffers buffers = new RowGroupBuffers(MemoryTag.NATIVE_DEFAULT, true)) {
                    buffers.setMemoryTracker(tracker);
                    buffers.reopen();
                    buffers.installExternalColumnViews(0, views.getAddress(), 1);
                    Assert.assertEquals(initialBytes, tracker.getUsed());
                    final long blockerSize = limit - tracker.getUsed() - 1;
                    final long blocker = Unsafe.malloc(blockerSize, MemoryTag.NATIVE_DEFAULT, tracker);
                    try {
                        final long used = tracker.getUsed();
                        assertOom(buffers, 8, views, "query memory limit exceeded");
                        Assert.assertEquals("failed growth must return its charge", used, tracker.getUsed());
                        assertView(buffers, 0, data);
                    } finally {
                        Unsafe.free(blocker, blockerSize, MemoryTag.NATIVE_DEFAULT, tracker);
                    }
                    buffers.installExternalColumnViews(8, views.getAddress(), 1);
                    assertView(buffers, 0, data);
                    assertView(buffers, 8, data);
                }
                Assert.assertEquals(0, tracker.getUsed());
                Assert.assertEquals("external storage still belongs to the caller", 42, data.get(0));
            }
        });
    }

    @Test
    public void testExternalViewsQueryLimitBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            // Calibrate the ABI-dependent shell size; the boundary contract is independent of its layout.
            final long allocationBytes = measureInitialAllocation();
            for (int delta : new int[]{-1, 0, 1}) {
                final long limit = allocationBytes + delta;
                try (
                        DirectLongList data = new DirectLongList(2, MemoryTag.NATIVE_DEFAULT);
                        DirectLongList views = new DirectLongList(4, MemoryTag.NATIVE_DEFAULT);
                        PerQueryMemoryTrackerProvider provider = newProvider(limit);
                        MemoryTracker tracker = provider.acquire(AllowAllSecurityContext.INSTANCE, 1, MemoryTrackerWorkload.QUERY)
                ) {
                    prepareViews(data, views);
                    try (RowGroupBuffers buffers = new RowGroupBuffers(MemoryTag.NATIVE_DEFAULT, true)) {
                        buffers.setMemoryTracker(tracker);
                        buffers.reopen();
                        if (delta < 0) {
                            assertOom(buffers, 0, views, "query memory limit exceeded");
                            Assert.assertEquals(0, tracker.getUsed());
                        } else {
                            buffers.installExternalColumnViews(0, views.getAddress(), 1);
                            assertView(buffers, 0, data);
                            Assert.assertEquals(allocationBytes, tracker.getUsed());
                        }
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(42, data.get(0));
                }
            }
        });
    }

    @Test
    public void testMalformedExternalViewIsNotOutOfMemory() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    DirectLongList data = new DirectLongList(2, MemoryTag.NATIVE_DEFAULT);
                    DirectLongList views = new DirectLongList(4, MemoryTag.NATIVE_DEFAULT);
                    RowGroupBuffers buffers = new RowGroupBuffers(MemoryTag.NATIVE_DEFAULT)
            ) {
                prepareViews(data, views);
                views.set(0, 0);
                try {
                    buffers.installExternalColumnViews(0, views.getAddress(), 1);
                    Assert.fail("a non-empty view must have a data pointer");
                } catch (CairoException e) {
                    Assert.assertFalse(e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "external column has null pointer with non-zero size, column index: 0");
                }
                views.set(0, data.getAddress());
                buffers.installExternalColumnViews(0, views.getAddress(), 1);
                assertView(buffers, 0, data);
            }
        });
    }

    private static void assertOom(RowGroupBuffers buffers, int columnOffset, DirectLongList views, String message) {
        try {
            buffers.installExternalColumnViews(columnOffset, views.getAddress(), 1);
            Assert.fail("expected native allocation limit failure");
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), message);
            Assert.assertTrue(e.getFlyweightMessage().toString(), e.isOutOfMemory());
        }
    }

    private static void assertView(RowGroupBuffers buffers, int column, DirectLongList data) {
        Assert.assertEquals(data.getAddress(), buffers.getChunkDataPtr(column));
        Assert.assertEquals(2 * Long.BYTES, buffers.getChunkDataSize(column));
        Assert.assertEquals(42, Unsafe.getLong(buffers.getChunkDataPtr(column)));
        Assert.assertEquals(84, Unsafe.getLong(buffers.getChunkDataPtr(column) + Long.BYTES));
        Assert.assertEquals(0, buffers.getChunkAuxPtr(column));
        Assert.assertEquals(0, buffers.getChunkAuxSize(column));
    }

    private static long measureInitialAllocation() throws Exception {
        try (
                DirectLongList data = new DirectLongList(2, MemoryTag.NATIVE_DEFAULT);
                DirectLongList views = new DirectLongList(4, MemoryTag.NATIVE_DEFAULT);
                PerQueryMemoryTrackerProvider provider = newProvider(0);
                MemoryTracker tracker = provider.acquire(AllowAllSecurityContext.INSTANCE, 1, MemoryTrackerWorkload.QUERY)
        ) {
            prepareViews(data, views);
            final long bytes;
            try (RowGroupBuffers buffers = new RowGroupBuffers(MemoryTag.NATIVE_DEFAULT, true)) {
                buffers.setMemoryTracker(tracker);
                buffers.reopen();
                buffers.installExternalColumnViews(0, views.getAddress(), 1);
                assertView(buffers, 0, data);
                bytes = tracker.getUsed();
                Assert.assertTrue(bytes > 1);
            }
            Assert.assertEquals(0, tracker.getUsed());
            return bytes;
        }
    }

    private static PerQueryMemoryTrackerProvider newProvider(long limit) {
        return new PerQueryMemoryTrackerProvider(new DefaultCairoConfiguration(root) {
            @Override
            public long getQueryMemoryLimitBytes() {
                return limit;
            }
        });
    }

    private static void prepareViews(DirectLongList data, DirectLongList views) {
        data.add(42);
        data.add(84);
        views.add(data.getAddress());
        views.add(2 * Long.BYTES);
        views.add(0);
        views.add(0);
    }
}
