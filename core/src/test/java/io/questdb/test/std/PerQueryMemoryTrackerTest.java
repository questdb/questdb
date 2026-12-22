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

package io.questdb.test.std;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.SingleRecordSink;
import io.questdb.cairo.map.OrderedMap;
import io.questdb.cairo.map.Unordered4Map;
import io.questdb.cairo.map.Unordered8Map;
import io.questdb.cairo.map.UnorderedVarcharMap;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.griffin.engine.groupby.FastGroupByAllocator;
import io.questdb.griffin.engine.join.LongChain;
import io.questdb.griffin.engine.orderby.LongTreeChain;
import io.questdb.std.DirectLongHashSet;
import io.questdb.std.DirectLongList;
import io.questdb.std.DirectLongLongHashMap;
import io.questdb.std.DirectMultiIntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryPages;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.ObjList;
import io.questdb.std.PerQueryMemoryTracker;
import io.questdb.std.PerQueryMemoryTrackerProvider;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.Closeable;
import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

public class PerQueryMemoryTrackerTest {

    @ClassRule
    public static final TemporaryFolder temp = new TemporaryFolder();
    private static final SecurityContext SEC = AllowAllSecurityContext.INSTANCE;

    @Test
    public void testAcquireAssertsCleanRecycleOnDirtyRelease() throws Exception {
        // The init() recycle guard is a Java assertion, so it only fires under -ea. QuestDB CI
        // runs with assertions enabled; skip cleanly if they are off so the test never false-passes.
        boolean assertionsEnabled = false;
        //noinspection AssertWithSideEffects,ConstantConditions
        assert assertionsEnabled = true;
        Assume.assumeTrue("requires -ea", assertionsEnabled);

        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(0, 0, 0)) {
                // Charge a tracker and release it without freeing, so it returns to the pool dirty.
                MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                long p = Unsafe.malloc(256, MemoryTag.NATIVE_DEFAULT, t);
                Assert.assertEquals(256, t.getUsed());
                t.close();

                // Re-acquiring the recycled block must trip the guard at init().
                try {
                    provider.acquire(SEC, 2, MemoryTrackerWorkload.QUERY);
                    Assert.fail("expected AssertionError on dirty recycle");
                } catch (AssertionError e) {
                    TestUtils.assertContains(e.getMessage(), "tracker recycled with used=256");
                }

                // The failed acquire popped t and left it un-reset and unpooled. Credit the
                // leaked block back through t, then recycle t cleanly so provider.close() frees it.
                Unsafe.free(p, 256, MemoryTag.NATIVE_DEFAULT, t);
                Assert.assertEquals(0, t.getUsed());
                t.close();
            }
        });
    }

    @Test
    public void testAcquireReadsLimitFromConfigEachAcquire() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // The provider must read the configured limit on every acquire so a dynamic
            // config reload that changes the limit applies to subsequently acquired trackers.
            LimitsConfiguration config = new LimitsConfiguration(1024, 0, 0);
            try (PerQueryMemoryTrackerProvider provider = new PerQueryMemoryTrackerProvider(config)) {
                MemoryTracker t1 = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                Assert.assertEquals(1024, t1.getLimit());
                t1.close();

                // Simulate a reload bumping the limit.
                config.queryLimit = 4096;

                // The pool hands back the same skeleton, but the freshly read limit must win.
                MemoryTracker t2 = provider.acquire(SEC, 2, MemoryTrackerWorkload.QUERY);
                Assert.assertSame(t1, t2);
                Assert.assertEquals(4096, t2.getLimit());
                t2.close();

                // A reload back to unlimited must also take effect.
                config.queryLimit = 0;
                MemoryTracker t3 = provider.acquire(SEC, 3, MemoryTrackerWorkload.QUERY);
                Assert.assertEquals(0, t3.getLimit());
                t3.close();
            }
        });
    }

    @Test
    public void testAcquireResetsUsedAndAppliesLimit() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(1024, 2048, 4096)) {
                MemoryTracker t = provider.acquire(SEC, 7, MemoryTrackerWorkload.QUERY);
                Assert.assertEquals(0, t.getUsed());
                Assert.assertEquals(1024, t.getLimit());
                Assert.assertEquals(7, t.getQueryId());
                Assert.assertEquals(MemoryTrackerWorkload.QUERY, t.getWorkload());

                // Charge something against the tracker, then close.
                long p = Unsafe.malloc(256, MemoryTag.NATIVE_DEFAULT, t);
                Assert.assertEquals(256, t.getUsed());
                Unsafe.free(p, 256, MemoryTag.NATIVE_DEFAULT, t);
                Assert.assertEquals(0, t.getUsed());
                t.close();

                // Re-acquire for a different workload; counter and limit must be reset to the
                // MAT_VIEW_REFRESH values.
                MemoryTracker t2 = provider.acquire(SEC, 42, MemoryTrackerWorkload.MAT_VIEW_REFRESH);
                Assert.assertEquals(0, t2.getUsed());
                Assert.assertEquals(2048, t2.getLimit());
                Assert.assertEquals(42, t2.getQueryId());
                Assert.assertEquals(MemoryTrackerWorkload.MAT_VIEW_REFRESH, t2.getWorkload());
                t2.close();
            }
        });
    }

    @Test
    public void testAllocationRetriesWhoeverFreedTheMemory() throws Exception {
        // Two allocations past the limit at once: the reclaimer frees its memory for one, and the other finds nothing to
        // free when it asks. The second must still try again, since the memory is free by then. The reclaimer here
        // stands in for both: it frees nothing of its own and a block another thread held.
        assertWithReclaimers(1024, (tracker, reclaimers) -> {
            final long[] other = {Unsafe.malloc(600, MemoryTag.NATIVE_DEFAULT, tracker)};
            final MemoryTracker.Reclaimer reclaimer = () -> other[0] = Unsafe.free(other[0], 600, MemoryTag.NATIVE_DEFAULT, tracker);
            Assert.assertTrue(tracker.addReclaimer(reclaimer));
            try {
                final long ptr = Unsafe.malloc(500, MemoryTag.NATIVE_DEFAULT, tracker);
                Assert.assertEquals(500, tracker.getUsed());
                Unsafe.free(ptr, 500, MemoryTag.NATIVE_DEFAULT, tracker);
            } finally {
                tracker.removeReclaimer(reclaimer);
                if (other[0] != 0) {
                    Unsafe.free(other[0], 600, MemoryTag.NATIVE_DEFAULT, tracker);
                }
            }
        });
    }

    @Test
    public void testAllocationWithinLimitAsksNoReclaimer() throws Exception {
        assertWithReclaimers(1024, (tracker, reclaimers) -> {
            final BlockReclaimer reclaimer = reclaimers.add(100);
            final long ptr = Unsafe.malloc(200, MemoryTag.NATIVE_DEFAULT, tracker);
            Assert.assertEquals(300, tracker.getUsed());
            Assert.assertEquals(0, reclaimer.askCount);
            Unsafe.free(ptr, 200, MemoryTag.NATIVE_DEFAULT, tracker);
        });
    }

    @Test
    public void testContainersChargeTrackerAttachedToHeldMemory() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(0, 0, 0)) {
                final MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                final ArrayColumnTypes types = new ArrayColumnTypes();
                types.add(ColumnType.LONG);

                assertTrackerAttachBalanced(t, new DirectLongLongHashMap(16, 0.5, 0, 0, MemoryTag.NATIVE_DEFAULT), DirectLongLongHashMap::setMemoryTracker);
                assertTrackerAttachBalanced(t, new MemoryPages(1024, 16), MemoryPages::setMemoryTracker);
                assertTrackerAttachBalanced(t, new DirectLongHashSet(16), DirectLongHashSet::setMemoryTracker);
                final DirectMultiIntHashSet intSet = new DirectMultiIntHashSet(1, 16, 0.5, 1, 0);
                intSet.reopen();
                assertTrackerAttachBalanced(t, intSet, DirectMultiIntHashSet::setMemoryTracker);
                final MemoryCARWImpl mem = new MemoryCARWImpl(1024, 16, MemoryTag.NATIVE_DEFAULT);
                mem.putLong(42);
                assertTrackerAttachBalanced(t, mem, MemoryCARWImpl::setMemoryTracker);
                assertTrackerAttachBalanced(t, new OrderedMap(1024, types, types, 16, 0.5, 1), OrderedMap::setMemoryTracker);
                assertTrackerAttachBalanced(t, new Unordered4Map(ColumnType.INT, types, 16, 0.5, 1), Unordered4Map::setMemoryTracker);
                assertTrackerAttachBalanced(t, new Unordered8Map(ColumnType.LONG, types, 16, 0.5, 1), Unordered8Map::setMemoryTracker);
                assertTrackerAttachBalanced(t, new UnorderedVarcharMap(types, 16, 0.5, 1, 1024, 64 * 1024), UnorderedVarcharMap::setMemoryTracker);
                final SingleRecordSink sink = new SingleRecordSink(1024, MemoryTag.NATIVE_DEFAULT, "test", null);
                sink.reopen();
                assertTrackerAttachBalanced(t, sink, SingleRecordSink::setMemoryTracker);
                assertTrackerAttachBalanced(t, new LongTreeChain(1024, 1024 * 1024, 1024, 1024 * 1024, null, null), LongTreeChain::setMemoryTracker);
                assertTrackerAttachBalanced(t, new LongChain(1024, 16), LongChain::setMemoryTracker);
                final FastGroupByAllocator allocator = new FastGroupByAllocator(1024, 1024 * 1024);
                allocator.malloc(16);
                assertTrackerAttachBalanced(t, allocator, FastGroupByAllocator::setMemoryTracker);
                t.close();
            }
        });
    }

    @Test
    public void testDirectLongListTrackerAttachedAfterAllocation() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(0, 0, 0)) {
                final MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                try (DirectLongList list = new DirectLongList(16, MemoryTag.NATIVE_LONG_LIST)) {
                    list.add(7);
                    list.setMemoryTracker(t);
                    Assert.assertEquals(16 * Long.BYTES, t.getUsed());
                    list.setMemoryTracker(t);
                    Assert.assertEquals(16 * Long.BYTES, t.getUsed());
                    for (int i = 0; i < 100; i++) {
                        list.add(i);
                    }
                    Assert.assertEquals(list.getCapacity() * Long.BYTES, t.getUsed());
                    Assert.assertEquals(7, list.get(0));
                    Assert.assertEquals(99, list.get(100));
                }
                Assert.assertEquals(0, t.getUsed());
                t.close();
            }
        });
    }

    @Test
    public void testDirectLongListTrackerAttachBeyondLimitKeepsCharge() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(64, 0, 0)) {
                final MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                try (DirectLongList list = new DirectLongList(16, MemoryTag.NATIVE_LONG_LIST)) {
                    try {
                        list.setMemoryTracker(t);
                        Assert.fail("expected the per-query limit to reject the attach");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    }
                    Assert.assertEquals(0, t.getUsed());
                    list.add(42);
                }
                Assert.assertEquals(0, t.getUsed());
                t.close();
            }
        });
    }

    @Test
    public void testFreeNullTrackerDegradesToGlobal() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            long ptr = Unsafe.malloc(64, MemoryTag.NATIVE_DEFAULT, null);
            Assert.assertNotEquals(0, ptr);
            long ret = Unsafe.free(ptr, 64, MemoryTag.NATIVE_DEFAULT, null);
            Assert.assertEquals(0, ret);
        });
    }

    @Test
    public void testGetAvailableBytesAcrossQueryGroupAndProcessLimits() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // 1) Unlimited plain tracker returns Long.MAX_VALUE.
            try (PerQueryMemoryTrackerProvider provider = newProvider(0, 0, 0)) {
                final MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                try {
                    Assert.assertEquals(Long.MAX_VALUE, t.getAvailableBytes());
                } finally {
                    t.close();
                }
            }

            // 2) Limited plain tracker returns signed headroom, including negative deficit when used > limit.
            try (PerQueryMemoryTrackerProvider provider = newProvider(1_024, 0, 0)) {
                final MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                long ptr = 0;
                try {
                    Assert.assertEquals(1_024L, t.getAvailableBytes());
                    ptr = Unsafe.malloc(600, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertEquals(424L, t.getAvailableBytes());
                    Unsafe.putLongVolatile(t.nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, 400L);
                    Assert.assertEquals(-200L, t.getAvailableBytes());
                } finally {
                    if (ptr != 0) {
                        Unsafe.free(ptr, 600, MemoryTag.NATIVE_DEFAULT, t);
                    }
                    t.close();
                }
            }

            // 3) Resource Group tracker with queryLimit == 0 enforces group and process headroom.
            final long groupBlock = Unsafe.malloc(Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
            final long processBlock = Unsafe.malloc(Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
            Vect.memset(groupBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
            Vect.memset(processBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
            final ResourceMemoryTestTracker rg = new ResourceMemoryTestTracker();
            boolean isResourceMemoryConfigured = false;
            try {
                rg.bindResourceMemory(groupBlock, processBlock);
                isResourceMemoryConfigured = true;
                // All limits zero => Long.MAX_VALUE.
                Assert.assertEquals(Long.MAX_VALUE, rg.getAvailableBytes());

                // Group limit active with queryLimit == 0.
                Unsafe.putLongVolatile(groupBlock + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, 10_000L);
                Unsafe.putLongVolatile(groupBlock + Unsafe.MEMORY_TRACKER_USED_OFFSET, 3_000L);
                Assert.assertEquals(7_000L, rg.getAvailableBytes());

                // Tighter process limit wins over group limit.
                Unsafe.putLongVolatile(processBlock + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, 5_000L);
                Unsafe.putLongVolatile(processBlock + Unsafe.MEMORY_TRACKER_USED_OFFSET, 4_200L);
                Assert.assertEquals(800L, rg.getAvailableBytes());

                // Tighter query limit wins over both group and process limits.
                rg.updateLimit(groupBlock, 500L);
                Assert.assertEquals(500L, rg.getAvailableBytes());

                // Over-limit group usage yields negative signed headroom.
                Unsafe.putLongVolatile(groupBlock + Unsafe.MEMORY_TRACKER_USED_OFFSET, 11_500L);
                Assert.assertEquals(-1_500L, rg.getAvailableBytes());

                rg.detachAndClearResourceMemory();
                isResourceMemoryConfigured = false;

                // Destroyed tracker (nativeAddress == 0) safely returns Long.MAX_VALUE.
                rg.destroy();
                Assert.assertEquals(Long.MAX_VALUE, rg.getAvailableBytes());
            } finally {
                if (isResourceMemoryConfigured) {
                    rg.detachAndClearResourceMemory();
                }
                if (rg.nativeAddress() != 0) {
                    rg.destroy();
                }
                Unsafe.free(processBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
                Unsafe.free(groupBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
            }
        });
    }

    @Test
    public void testGetEffectiveLimit() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long groupBlock = Unsafe.malloc(Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
            final long processBlock = Unsafe.malloc(Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
            Vect.memset(groupBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
            Vect.memset(processBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
            final ResourceMemoryTestTracker tracker = new ResourceMemoryTestTracker();
            boolean isResourceMemoryConfigured = false;
            try {
                // Plain OSS tracker returns its configured query limit (0 when unlimited or negative).
                Assert.assertEquals(0L, tracker.getEffectiveLimit());
                tracker.setLimit(-1L);
                Assert.assertEquals(0L, tracker.getEffectiveLimit());
                tracker.setLimit(4096L);
                Assert.assertEquals(4096L, tracker.getEffectiveLimit());

                // Resource Group tracker with all limits unset (UNLIMITED DEFAULT group) returns 0.
                tracker.setLimit(0L);
                tracker.bindResourceMemory(groupBlock, processBlock);
                isResourceMemoryConfigured = true;
                Assert.assertEquals(0L, tracker.getEffectiveLimit());

                // Narrowest positive limit across query, group, and process scopes wins.
                tracker.updateLimit(groupBlock, 10_000L);
                Assert.assertEquals(10_000L, tracker.getEffectiveLimit());

                Unsafe.putLongVolatile(groupBlock + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, 5_000L);
                Unsafe.putLongVolatile(processBlock + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, 20_000L);
                Assert.assertEquals(5_000L, tracker.getEffectiveLimit());

                Unsafe.putLongVolatile(processBlock + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, 2_000L);
                Assert.assertEquals(2_000L, tracker.getEffectiveLimit());

                tracker.updateLimit(groupBlock, 1_000L);
                Assert.assertEquals(1_000L, tracker.getEffectiveLimit());

                // Query and group unlimited while process limit is active.
                tracker.updateLimit(groupBlock, 0L);
                Unsafe.putLongVolatile(groupBlock + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, 0L);
                Assert.assertEquals(2_000L, tracker.getEffectiveLimit());

                // Reset all scopes back to 0: returns 0 again.
                Unsafe.putLongVolatile(processBlock + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, 0L);
                Assert.assertEquals(0L, tracker.getEffectiveLimit());
                tracker.updateLimit(groupBlock, 0L);

                tracker.detachAndClearResourceMemory();
                isResourceMemoryConfigured = false;

                // Destroyed tracker (nativeAddress == 0) safely returns 0.
                tracker.destroy();
                Assert.assertEquals(0L, tracker.getEffectiveLimit());
            } finally {
                if (isResourceMemoryConfigured) {
                    tracker.detachAndClearResourceMemory();
                }
                if (tracker.nativeAddress() != 0) {
                    tracker.destroy();
                }
                Unsafe.free(groupBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
                Unsafe.free(processBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
            }
        });
    }

    @Test
    public void testGetNativeAllocatorIsStableAcrossCalls() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(0, 0, 0)) {
                MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                try {
                    long a1 = Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT, t);
                    long a2 = Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertNotEquals(0, a1);
                    Assert.assertEquals(a1, a2);

                    // Different tag should yield a different allocator.
                    long b = Unsafe.getNativeAllocator(MemoryTag.NATIVE_O3, t);
                    Assert.assertNotEquals(0, b);
                    Assert.assertNotEquals(a1, b);

                    // Null tracker degrades to the global static allocator for that tag.
                    long g = Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT, null);
                    Assert.assertEquals(Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT), g);
                    Assert.assertNotEquals(a1, g);
                } finally {
                    t.close();
                }
            }
        });
    }

    @Test
    public void testMallocBeyondLimitThrowsPerQueryMessage() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(1024, 0, 0)) {
                MemoryTracker t = provider.acquire(SEC, 11, MemoryTrackerWorkload.QUERY);
                try {
                    long ptr = Unsafe.malloc(512, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertEquals(512, t.getUsed());
                    try {
                        Unsafe.malloc(513, MemoryTag.NATIVE_DEFAULT, t);
                        Assert.fail("expected CairoException on per-query breach");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                        String msg = e.getFlyweightMessage().toString();
                        TestUtils.assertContains(msg, "query memory limit exceeded");
                        TestUtils.assertContains(msg, "workload=QUERY");
                        TestUtils.assertContains(msg, "queryId=11");
                        TestUtils.assertContains(msg, "limit=1024");
                        TestUtils.assertContains(msg, "used=512");
                        TestUtils.assertContains(msg, "size=513");
                        TestUtils.assertContains(msg, "memoryTag=" + MemoryTag.NATIVE_DEFAULT);
                    }
                    // Counter must be unchanged on a rejected allocation.
                    Assert.assertEquals(512, t.getUsed());
                    Unsafe.free(ptr, 512, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertEquals(0, t.getUsed());
                } finally {
                    t.close();
                }
            }
        });
    }

    @Test
    public void testMallocExactlyAtLimitSucceeds() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(1024, 0, 0)) {
                MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                try {
                    long ptr = Unsafe.malloc(1024, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertEquals(1024, t.getUsed());
                    Unsafe.free(ptr, 1024, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertEquals(0, t.getUsed());
                } finally {
                    t.close();
                }
            }
        });
    }

    @Test
    public void testMallocNullTrackerDegradesToGlobal() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // No tracker: behaves exactly like the existing two-arg malloc.
            long ptr = Unsafe.malloc(64, MemoryTag.NATIVE_DEFAULT, null);
            Assert.assertNotEquals(0, ptr);
            Unsafe.free(ptr, 64, MemoryTag.NATIVE_DEFAULT, null);
        });
    }

    @Test
    public void testMultiThreadedPoolContention() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(8192, 0, 0)) {
                final int threadCount = 16;
                final int iterationsPerThread = 200;
                final CountDownLatch start = new CountDownLatch(1);
                final CountDownLatch done = new CountDownLatch(threadCount);
                final AtomicInteger failures = new AtomicInteger();
                Thread[] threads = new Thread[threadCount];
                for (int i = 0; i < threadCount; i++) {
                    threads[i] = new Thread(() -> {
                        try {
                            start.await();
                            for (int j = 0; j < iterationsPerThread; j++) {
                                MemoryTracker t = provider.acquire(SEC, j, MemoryTrackerWorkload.QUERY);
                                long p = Unsafe.malloc(128, MemoryTag.NATIVE_DEFAULT, t);
                                Assert.assertEquals(128, t.getUsed());
                                Unsafe.free(p, 128, MemoryTag.NATIVE_DEFAULT, t);
                                t.close();
                            }
                        } catch (Throwable e) {
                            failures.incrementAndGet();
                            e.printStackTrace();
                        } finally {
                            done.countDown();
                        }
                    });
                    threads[i].start();
                }
                start.countDown();
                done.await();
                Assert.assertEquals(0, failures.get());
                // The pool should now hold at most as many trackers as the peak concurrency.
                Assert.assertTrue(provider.getPooledCount() <= threadCount);
            }
        });
    }

    @Test
    public void testPoolReuseKeepsSameNativeBlock() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(1024, 0, 0)) {
                MemoryTracker t1 = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                long addr1 = t1.nativeAddress();
                t1.close();

                MemoryTracker t2 = provider.acquire(SEC, 2, MemoryTrackerWorkload.QUERY);
                // Pool returned the same skeleton, so the underlying native block is reused.
                Assert.assertSame(t1, t2);
                Assert.assertEquals(addr1, t2.nativeAddress());
                t2.close();
            }
        });
    }

    @Test
    public void testReallocBreachLeavesOldBlockIntact() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(1024, 0, 0)) {
                MemoryTracker t = provider.acquire(SEC, 3, MemoryTrackerWorkload.QUERY);
                try {
                    long ptr = Unsafe.malloc(256, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertEquals(256, t.getUsed());

                    // Write a sentinel into the existing block.
                    Unsafe.putLong(ptr, 0xDEADBEEFL);

                    // Try to grow well past the per-query limit.
                    try {
                        Unsafe.realloc(ptr, 256, 4096, MemoryTag.NATIVE_DEFAULT, t);
                        Assert.fail("expected breach on grow");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    }

                    // Strong exception safety: the old block must be intact and the counter unchanged.
                    Assert.assertEquals(256, t.getUsed());
                    Assert.assertEquals(0xDEADBEEFL, Unsafe.getLong(ptr));

                    Unsafe.free(ptr, 256, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertEquals(0, t.getUsed());
                } finally {
                    t.close();
                }
            }
        });
    }

    @Test
    public void testReallocGrowAndShrinkUpdatesBothCounters() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(4096, 0, 0)) {
                MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                try {
                    long globalBefore = Unsafe.getRssMemUsed();

                    long ptr = Unsafe.malloc(128, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertEquals(128, t.getUsed());
                    Assert.assertEquals(globalBefore + 128, Unsafe.getRssMemUsed());

                    ptr = Unsafe.realloc(ptr, 128, 512, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertEquals(512, t.getUsed());
                    Assert.assertEquals(globalBefore + 512, Unsafe.getRssMemUsed());

                    ptr = Unsafe.realloc(ptr, 512, 64, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertEquals(64, t.getUsed());
                    Assert.assertEquals(globalBefore + 64, Unsafe.getRssMemUsed());

                    Unsafe.free(ptr, 64, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertEquals(0, t.getUsed());
                    Assert.assertEquals(globalBefore, Unsafe.getRssMemUsed());
                } finally {
                    t.close();
                }
            }
        });
    }

    @Test
    public void testReclaimerCapacity() throws Exception {
        assertWithReclaimers(1024, (tracker, reclaimers) -> {
            for (int i = 0; i < MemoryTracker.MAX_RECLAIMER_COUNT; i++) {
                reclaimers.add(0);
            }
            Assert.assertEquals(MemoryTracker.MAX_RECLAIMER_COUNT, tracker.getReclaimerCount());
            final BlockReclaimer extra = new BlockReclaimer(tracker, 0);
            Assert.assertFalse(tracker.addReclaimer(extra));
            tracker.removeReclaimer(reclaimers.get(3));
            Assert.assertTrue(tracker.addReclaimer(extra));
            Assert.assertEquals(MemoryTracker.MAX_RECLAIMER_COUNT, tracker.getReclaimerCount());
            tracker.removeReclaimer(extra);
        });
    }

    @Test
    public void testReclaimerFreeingNothingLeavesLimitError() throws Exception {
        assertWithReclaimers(1024, (tracker, reclaimers) -> {
            final BlockReclaimer reclaimer = reclaimers.add(0);
            final long ptr = Unsafe.malloc(600, MemoryTag.NATIVE_DEFAULT, tracker);
            try {
                Unsafe.malloc(500, MemoryTag.NATIVE_DEFAULT, tracker);
                Assert.fail("expected the per-query limit to reject the allocation");
            } catch (CairoException e) {
                Assert.assertTrue(e.isOutOfMemory());
                TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                TestUtils.assertContains(e.getFlyweightMessage(), "used=600");
                TestUtils.assertContains(e.getFlyweightMessage(), "size=500");
            }
            Assert.assertEquals(1, reclaimer.askCount);
            Assert.assertEquals(600, tracker.getUsed());
            Unsafe.free(ptr, 600, MemoryTag.NATIVE_DEFAULT, tracker);
        });
    }

    @Test
    public void testReclaimerFreeingTooLittleLeavesLimitError() throws Exception {
        assertWithReclaimers(1024, (tracker, reclaimers) -> {
            final long ptr = Unsafe.malloc(600, MemoryTag.NATIVE_DEFAULT, tracker);
            final BlockReclaimer reclaimer = reclaimers.add(300);
            Assert.assertEquals(900, tracker.getUsed());
            try {
                Unsafe.malloc(500, MemoryTag.NATIVE_DEFAULT, tracker);
                Assert.fail("expected the per-query limit to reject the allocation");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "used=600");
                TestUtils.assertContains(e.getFlyweightMessage(), "size=500");
            }
            // The reclaimer freed its block, though the allocation did not fit after all.
            Assert.assertEquals(1, reclaimer.askCount);
            Assert.assertEquals(0, reclaimer.ptr);
            Assert.assertEquals(600, tracker.getUsed());
            Unsafe.free(ptr, 600, MemoryTag.NATIVE_DEFAULT, tracker);
        });
    }

    @Test
    public void testReclaimerFreesMemoryForReallocationPastLimit() throws Exception {
        assertWithReclaimers(1024, (tracker, reclaimers) -> {
            long ptr = Unsafe.malloc(300, MemoryTag.NATIVE_DEFAULT, tracker);
            final BlockReclaimer reclaimer = reclaimers.add(600);
            ptr = Unsafe.realloc(ptr, 300, 700, MemoryTag.NATIVE_DEFAULT, tracker);
            Assert.assertEquals(700, tracker.getUsed());
            Assert.assertEquals(1, reclaimer.askCount);
            Unsafe.free(ptr, 700, MemoryTag.NATIVE_DEFAULT, tracker);
        });
    }

    @Test
    public void testReclaimersFreeMemoryForAllocationPastLimit() throws Exception {
        assertWithReclaimers(1024, (tracker, reclaimers) -> {
            final BlockReclaimer first = reclaimers.add(400);
            final BlockReclaimer second = reclaimers.add(400);
            // 800 + 500 passes the limit, and 500 needs both blocks gone: the tracker asks every reclaimer.
            final long ptr = Unsafe.malloc(500, MemoryTag.NATIVE_DEFAULT, tracker);
            Assert.assertEquals(500, tracker.getUsed());
            Assert.assertEquals(1, first.askCount);
            Assert.assertEquals(1, second.askCount);
            Unsafe.free(ptr, 500, MemoryTag.NATIVE_DEFAULT, tracker);
        });
    }

    @Test
    public void testReleaseListenerSeesTrackerBeforePool() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(0, 0, 0)) {
                final MemoryTracker tracker = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                final long ptr = Unsafe.malloc(256, MemoryTag.NATIVE_DEFAULT, tracker);
                final ObjList<MemoryTracker> releasedTrackers = new ObjList<>();
                final LongList usedAtRelease = new LongList();
                final IntList pooledCountAtRelease = new IntList();
                provider.setReleaseListener(released -> {
                    releasedTrackers.add(released);
                    usedAtRelease.add(released.getUsed());
                    pooledCountAtRelease.add(provider.getPooledCount());
                });

                // The tracker goes back to its pool still charged. The listener sees it with its charge, before
                // the pool holds it, so no other workload can have taken and reset it.
                tracker.close();
                Assert.assertEquals(1, releasedTrackers.size());
                Assert.assertSame(tracker, releasedTrackers.getQuick(0));
                Assert.assertEquals(256, usedAtRelease.getQuick(0));
                Assert.assertEquals(0, pooledCountAtRelease.getQuick(0));
                Assert.assertEquals(1, provider.getPooledCount());

                // Credit the charge through the pooled tracker, so that the provider destroys a clean tracker.
                Unsafe.free(ptr, 256, MemoryTag.NATIVE_DEFAULT, tracker);
                Assert.assertEquals(0, tracker.getUsed());

                // A cleared listener sees no further release, and the released tracker still goes back to its pool.
                provider.setReleaseListener(null);
                provider.acquire(SEC, 2, MemoryTrackerWorkload.QUERY).close();
                Assert.assertEquals(1, releasedTrackers.size());
                Assert.assertEquals(1, provider.getPooledCount());
            }
        });
    }

    @Test
    public void testRemovedReclaimerIsNotAsked() throws Exception {
        assertWithReclaimers(1024, (tracker, reclaimers) -> {
            final BlockReclaimer reclaimer = reclaimers.add(600);
            tracker.removeReclaimer(reclaimer);
            Assert.assertEquals(0, tracker.getReclaimerCount());
            try {
                Unsafe.malloc(500, MemoryTag.NATIVE_DEFAULT, tracker);
                Assert.fail("expected the per-query limit to reject the allocation");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "used=600");
            }
            Assert.assertEquals(0, reclaimer.askCount);
        });
    }

    @Test
    public void testUnlimitedTrackerTakesNoReclaimer() throws Exception {
        // No allocation passes a limit, so the tracker would never ask a reclaimer.
        assertWithReclaimers(0, (tracker, reclaimers) -> {
            Assert.assertFalse(tracker.addReclaimer(new BlockReclaimer(tracker, 0)));
            Assert.assertEquals(0, tracker.getReclaimerCount());
        });
    }

    @Test
    public void testUnlimitedTrackerNeverBreaches() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(0, 0, 0)) {
                MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                try {
                    Assert.assertEquals(0, t.getLimit());
                    long p = Unsafe.malloc(1024 * 1024, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertEquals(1024 * 1024, t.getUsed());
                    Unsafe.free(p, 1024 * 1024, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertEquals(0, t.getUsed());
                } finally {
                    t.close();
                }
            }
        });
    }

    @Test
    public void testWorkloadSelectsRightLimit() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(100, 200, 300)) {
                MemoryTracker q = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                Assert.assertEquals(100, q.getLimit());
                q.close();

                MemoryTracker mv = provider.acquire(SEC, 2, MemoryTrackerWorkload.MAT_VIEW_REFRESH);
                Assert.assertEquals(200, mv.getLimit());
                mv.close();

                MemoryTracker w = provider.acquire(SEC, 3, MemoryTrackerWorkload.WAL_APPLY);
                Assert.assertEquals(300, w.getLimit());
                w.close();
            }
        });
    }

    @Test
    public void testWrappedExceptionTypeIsCairoException() throws Exception {
        // Verifies that the per-query breach throws the exact same exception type
        // (CairoException with isOutOfMemory()) that the global RSS breach does, so
        // existing handlers continue to apply unchanged in both scopes.
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(16, 0, 0)) {
                MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                try {
                    try {
                        Unsafe.malloc(64, MemoryTag.NATIVE_DEFAULT, t);
                        Assert.fail();
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                        Assert.assertEquals(CairoException.NON_CRITICAL, e.getErrno());
                    }
                } finally {
                    t.close();
                }
            }
        });
    }

    @Test
    public void testProviderCloseDrainsPool() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            PerQueryMemoryTrackerProvider provider = newProvider(1024, 0, 0);
            // Pre-populate the pool with a few trackers.
            MemoryTracker a = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
            MemoryTracker b = provider.acquire(SEC, 2, MemoryTrackerWorkload.QUERY);
            MemoryTracker c = provider.acquire(SEC, 3, MemoryTrackerWorkload.QUERY);
            a.close();
            b.close();
            c.close();
            Assert.assertEquals(3, provider.getPooledCount());

            // close() must release every retained native block (verified by the
            // surrounding assertMemoryLeak).
            provider.close();
            Assert.assertEquals(0, provider.getPooledCount());
        });
    }

    private static <T extends Closeable> void assertTrackerAttachBalanced(
            MemoryTracker tracker,
            T container,
            BiConsumer<T, MemoryTracker> attach
    ) throws IOException {
        try (container) {
            attach.accept(container, tracker);
            Assert.assertTrue("attaching a tracker must charge the memory the container holds", tracker.getUsed() > 0);
        }
        Assert.assertEquals(0, tracker.getUsed());
    }

    private static void assertWithReclaimers(long limit, ReclaimerTest test) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(limit, 0, 0)) {
                final MemoryTracker tracker = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                final Reclaimers reclaimers = new Reclaimers(tracker);
                try {
                    test.run(tracker, reclaimers);
                } finally {
                    reclaimers.close();
                    tracker.close();
                }
            }
        });
    }

    private static PerQueryMemoryTrackerProvider newProvider(long queryLimit, long matViewRefreshLimit, long walApplyLimit) {
        return new PerQueryMemoryTrackerProvider(new LimitsConfiguration(queryLimit, matViewRefreshLimit, walApplyLimit));
    }

    /**
     * A {@link DefaultCairoConfiguration} whose three memory limits are mutable, so a test can
     * simulate a dynamic config reload by changing a limit between two acquisitions.
     */
    private static final class LimitsConfiguration extends DefaultCairoConfiguration {
        long matViewRefreshLimit;
        long queryLimit;
        long walApplyLimit;

        LimitsConfiguration(long queryLimit, long matViewRefreshLimit, long walApplyLimit) {
            super(temp.getRoot().getAbsolutePath());
            this.queryLimit = queryLimit;
            this.matViewRefreshLimit = matViewRefreshLimit;
            this.walApplyLimit = walApplyLimit;
        }

        @Override
        public long getMatViewRefreshMemoryLimitBytes() {
            return matViewRefreshLimit;
        }

        @Override
        public long getQueryMemoryLimitBytes() {
            return queryLimit;
        }

        @Override
        public long getWalApplyMemoryLimitBytes() {
            return walApplyLimit;
        }
    }

    @FunctionalInterface
    private interface ReclaimerTest {
        void run(MemoryTracker tracker, Reclaimers reclaimers) throws Exception;
    }

    // Holds a block charged to the tracker and frees it when the tracker asks.
    private static final class BlockReclaimer implements MemoryTracker.Reclaimer {
        private final long size;
        private final MemoryTracker tracker;
        private int askCount;
        private long ptr;

        private BlockReclaimer(MemoryTracker tracker, long size) {
            this.tracker = tracker;
            this.size = size;
            this.ptr = size > 0 ? Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT, tracker) : 0;
        }

        @Override
        public void reclaim() {
            askCount++;
            if (ptr != 0) {
                ptr = Unsafe.free(ptr, size, MemoryTag.NATIVE_DEFAULT, tracker);
            }
        }
    }

    // The reclaimers a test registers, which it frees and removes at the end.
    private static final class Reclaimers {
        private final ObjList<BlockReclaimer> list = new ObjList<>();
        private final MemoryTracker tracker;

        private Reclaimers(MemoryTracker tracker) {
            this.tracker = tracker;
        }

        private BlockReclaimer add(long size) {
            final BlockReclaimer reclaimer = new BlockReclaimer(tracker, size);
            list.add(reclaimer);
            Assert.assertTrue(tracker.addReclaimer(reclaimer));
            return reclaimer;
        }

        private void close() {
            for (int i = 0, n = list.size(); i < n; i++) {
                final BlockReclaimer reclaimer = list.getQuick(i);
                tracker.removeReclaimer(reclaimer);
                if (reclaimer.ptr != 0) {
                    reclaimer.ptr = Unsafe.free(reclaimer.ptr, reclaimer.size, MemoryTag.NATIVE_DEFAULT, tracker);
                }
            }
        }

        private BlockReclaimer get(int index) {
            return list.getQuick(index);
        }
    }

    private static final class ResourceMemoryTestTracker extends MemoryTracker {
        @Override
        public void close() {
        }

        @Override
        public long getQueryId() {
            return 1L;
        }

        @Override
        public MemoryTrackerWorkload getWorkload() {
            return MemoryTrackerWorkload.QUERY;
        }

        void bindResourceMemory(long groupAddress, long processAddress) {
            configureResourceMemory(groupAddress, processAddress);
        }

        void destroy() {
            destroyNativeBlock();
        }

        void detachAndClearResourceMemory() {
            closeResourceMemory();
            clearResourceMemory();
        }

        void setLimit(long limit) {
            Unsafe.putLongVolatile(nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, limit);
        }

        void updateLimit(long groupAddress, long limit) {
            updateResourceMemoryLimit(groupAddress, limit);
        }
    }
}
