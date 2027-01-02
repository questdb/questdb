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
import io.questdb.griffin.batch.QueryBudget;
import io.questdb.griffin.batch.kernel.NativePipelines;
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
import io.questdb.std.PerQueryMemoryTrackerProvider;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.StringSink;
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
import java.util.regex.Matcher;
import java.util.regex.Pattern;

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
    public void testBudgetFixReadAheadLeavesTheRoomOthersTakeWithoutAsking() throws Exception {
        // an exchange reads ahead only into the memory that is free past the room the query keeps for the others: a
        // quarter of the limit for the consumers that take memory without asking, and the share of the batch writers
        // that have not started yet, so all of them fit the limit, whatever the exchange found free
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(16_000, 0, 0)) {
                final MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                final QueryBudget b = t.getBudget();
                final QueryBudget.Handle input = new QueryBudget.Handle(QueryBudget.Kind.BATCH_WRITERS).withWriters(5);
                final QueryBudget.Handle readers = new QueryBudget.Handle(QueryBudget.Kind.BATCH_WRITERS).withWriters(5);
                final QueryBudget.Handle gather = new QueryBudget.Handle(QueryBudget.Kind.GATHER);
                final QueryBudget.Handle idle = new QueryBudget.Handle(QueryBudget.Kind.BATCH_WRITERS).withWriters(10);
                final QueryBudget.Handle writing = new QueryBudget.Handle(QueryBudget.Kind.BATCH_WRITERS).withWriters(10);
                final AtomicInteger wakes = new AtomicInteger();
                final QueryBudget.CapacityWaiter waiter = () -> {
                    wakes.incrementAndGet();
                    return false;
                };
                // what the query holds, the batches and the bursts of the others, while allocated
                long batches = 0;
                long bursts = 0;
                long held = 0;
                try {
                    b.register(input);
                    b.register(readers);
                    b.register(gather);
                    // 10 writers share an eighth of the limit, 200 bytes a batch, and up to twice that in buffers
                    Assert.assertEquals(200, b.getBatchByteLimit());
                    b.startWriting(input);
                    // the query holds 10_000, and the 5 writers that have not started keep their share, 2_000, beside a
                    // quarter of the limit, 4_000: nothing is left to read ahead into
                    held = Unsafe.malloc(10_000, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertEquals(0, b.availableGatherAheadBytes());
                    // the others start and write their share
                    b.startWriting(readers);
                    batches = Unsafe.malloc(2_000, MemoryTag.NATIVE_DEFAULT, t);
                    // the exchange may read ahead only past the room, of which nothing is free
                    Assert.assertEquals(-1, b.reserveGatherAhead(gather, 500, 4_000, 500, waiter));
                    b.cancelCapacityWait(waiter);
                    // the consumers that take memory without asking take the rest of the room, up to the limit
                    bursts = Unsafe.malloc(4_000, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertEquals(16_000, t.getUsed());
                    bursts = Unsafe.free(bursts, 4_000, MemoryTag.NATIVE_DEFAULT, t);
                    batches = Unsafe.free(batches, 2_000, MemoryTag.NATIVE_DEFAULT, t);
                    // with that memory free, it reads ahead into the 2_000 past the room, less the headroom of a head
                    Assert.assertEquals(1_500, b.reserveGatherAhead(gather, 500, 4_000, 500, waiter));
                    b.unregister(readers);
                    b.unregister(input);
                    b.changeGatherAhead(gather, -1_500);
                    // writers that never start keep their share until they unregister: 10 of 20 writers hold none of
                    // their half of the writers' quarter, 2_000
                    b.register(idle);
                    b.register(writing);
                    b.startWriting(writing);
                    Assert.assertEquals(0, b.availableGatherAheadBytes());
                    b.unregister(idle);
                    Assert.assertEquals(2_000, b.availableGatherAheadBytes());
                    Assert.assertEquals(0, wakes.get());
                } finally {
                    budgetFixUnregisterGather(b, gather);
                    budgetFixUnregister(b, input);
                    budgetFixUnregister(b, readers);
                    budgetFixUnregister(b, idle);
                    budgetFixUnregister(b, writing);
                    Unsafe.free(held, 10_000, MemoryTag.NATIVE_DEFAULT, t);
                    Unsafe.free(batches, 2_000, MemoryTag.NATIVE_DEFAULT, t);
                    Unsafe.free(bursts, 4_000, MemoryTag.NATIVE_DEFAULT, t);
                    t.close();
                }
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
    public void testDecodePagesKeepRoomForAHeadAndLetOneDriverDecode() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(1_000, 0, 0)) {
                final MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                try {
                    final QueryBudget b = t.getBudget();
                    final AtomicInteger wakes = new AtomicInteger();
                    final QueryBudget.CapacityWaiter waiter = () -> {
                        wakes.incrementAndGet();
                        return false;
                    };
                    final QueryBudget.Handle head = decodeDriver(b);
                    final QueryBudget.Handle other = decodeDriver(b);
                    // pages may take half the limit, 500 bytes: the head may take more
                    Assert.assertTrue(b.reserveDecodePages(head, 600, true, false, true, waiter));
                    // a driver ahead of the head needs room for its pages and for those of a head beside the head's
                    Assert.assertFalse(b.reserveDecodePages(other, 100, false, false, true, waiter));
                    // a driver of a delivery without a head goes on alone only
                    Assert.assertFalse(b.reserveDecodePages(other, 100, false, true, true, null));
                    // a driver may always keep or shrink what it holds
                    Assert.assertTrue(b.reserveDecodePages(head, 600, false, false, true, null));
                    Assert.assertTrue(b.reserveDecodePages(head, 300, false, false, true, null));
                    Assert.assertEquals(300, head.getBytes());
                    // the release of the last pages wakes the waiter, once
                    Assert.assertTrue(b.releaseDecodePages(head, 300));
                    b.wakeCapacityWaiters();
                    Assert.assertEquals(1, wakes.get());
                    b.wakeCapacityWaiters();
                    Assert.assertEquals(1, wakes.get());
                    Assert.assertFalse(b.releaseDecodePages(head, 0));
                    // alone, a driver without a head takes pages that leave no room for another
                    Assert.assertTrue(b.reserveDecodePages(other, 400, false, true, true, null));
                    Assert.assertFalse(b.reserveDecodePages(head, 1, false, true, true, waiter));
                    b.cancelCapacityWait(waiter);
                    Assert.assertFalse(b.releaseDecodePages(other, 400));
                    b.unregister(head);
                    b.unregister(other);
                } finally {
                    t.close();
                }
                // the next query of the pooled tracker starts with no pages and no room kept for a head: two drivers
                // ahead of the head take 200 bytes each beside a head unit of 200
                final MemoryTracker next = provider.acquire(SEC, 2, MemoryTrackerWorkload.QUERY);
                try {
                    Assert.assertSame(t, next);
                    final QueryBudget b = next.getBudget();
                    final QueryBudget.Handle first = decodeDriver(b);
                    final QueryBudget.Handle second = decodeDriver(b);
                    final QueryBudget.Handle third = decodeDriver(b);
                    Assert.assertTrue(b.reserveDecodePages(first, 100, false, false, true, null));
                    Assert.assertTrue(b.reserveDecodePages(second, 200, false, false, true, null));
                    Assert.assertFalse(b.reserveDecodePages(third, 200, false, false, true, null));
                    Assert.assertEquals(300, b.getDecodePageBytes());
                    Assert.assertFalse(b.releaseDecodePages(first, 100));
                    Assert.assertFalse(b.releaseDecodePages(second, 200));
                    b.unregister(first);
                    b.unregister(second);
                    b.unregister(third);
                } finally {
                    next.close();
                }
            }
            // without a limit the drivers reserve nothing
            try (PerQueryMemoryTrackerProvider provider = newProvider(0, 0, 0)) {
                final MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                try {
                    final QueryBudget.Handle driver = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER);
                    Assert.assertTrue(t.getBudget().reserveDecodePages(driver, Long.MAX_VALUE / 4, false, false, true, null));
                    Assert.assertTrue(t.getBudget().reserveDecodePages(driver, Long.MAX_VALUE / 4, false, false, true, null));
                    Assert.assertEquals(0, driver.getBytes());
                    Assert.assertEquals(0, t.getBudget().getDecodePageBytes());
                } finally {
                    t.close();
                }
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
    public void testBudgetWakeCancelsWaiterSafelyDuringPassAndParksBeforeWait() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(2_000, 0, 0)) {
                final MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                try {
                    final QueryBudget b = t.getBudget();
                    final QueryBudget.Handle head = decodeDriver(b);
                    final QueryBudget.Handle d1 = decodeDriver(b);
                    final QueryBudget.Handle d2 = decodeDriver(b);
                    final AtomicInteger parkedCalls = new AtomicInteger();
                    final AtomicInteger w1Calls = new AtomicInteger();
                    final AtomicInteger w2Calls = new AtomicInteger();

                    final QueryBudget.CapacityWaiter w2 = () -> {
                        w2Calls.incrementAndGet();
                        return true;
                    };
                    final QueryBudget.CapacityWaiter w1 = new QueryBudget.CapacityWaiter() {
                        @Override
                        public void beforeWait() {
                            parkedCalls.incrementAndGet();
                        }

                        @Override
                        public boolean onCapacityReleased() {
                            w1Calls.incrementAndGet();
                            // Cancel w2 mid-pass; w2 must NOT remain queued even when returning true
                            b.cancelCapacityWait(w2);
                            return 200 > b.availableDecodePageBytes(false);
                        }
                    };

                    // head holds 600 of the 1_000 decode share -> decodePageUnit=600, so d1/d2 (200 each) cannot fit
                    // beside head (600 + 200 + 600 > 1_000). After head releases 600, available is 400 >= 200 -> admits w1.
                    Assert.assertTrue(b.reserveDecodePages(head, 600, true, false, true, null));
                    Assert.assertFalse(b.reserveDecodePages(d1, 200, false, false, true, w1));
                    Assert.assertEquals(1, parkedCalls.get());
                    Assert.assertFalse(b.reserveDecodePages(d2, 200, false, false, true, w2));

                    Assert.assertTrue(b.releaseDecodePages(head, 600));
                    Assert.assertEquals(Long.MAX_VALUE, b.availableDecodePageBytes(true));
                    b.wakeCapacityWaiters();
                    Assert.assertEquals(1, w1Calls.get());
                    Assert.assertEquals(1, w2Calls.get());
                    // Second wake must not visit w1 (woken) or w2 (cancelled during pass 1)
                    b.wakeCapacityWaiters();
                    Assert.assertEquals(1, w1Calls.get());
                    Assert.assertEquals(1, w2Calls.get());

                    b.unregister(head);
                    b.unregister(d1);
                    b.unregister(d2);
                } finally {
                    t.close();
                }
            }
        });
    }

    @Test
    public void testBudgetSignedOverflowTinyLimitsFifoAndWakeExceptionSafety() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // 1. Tiny positive limit must clamp positive shares to >= 1 so 0 unambiguously means unlimited.
            try (PerQueryMemoryTrackerProvider provider = newProvider(4, 0, 0)) {
                final MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                try {
                    final QueryBudget b = t.getBudget();
                    final QueryBudget.Handle writers = new QueryBudget.Handle(QueryBudget.Kind.BATCH_WRITERS).withWriters(4);
                    final QueryBudget.Handle gather = new QueryBudget.Handle(QueryBudget.Kind.GATHER);
                    b.register(writers);
                    b.register(gather);
                    Assert.assertEquals(1, b.getBatchByteLimit());
                    Assert.assertEquals(1, b.getGatherByteLimit());
                    b.unregister(gather);
                    b.unregister(writers);
                } finally {
                    t.close();
                }
            }

            // 2. Huge charges near Long.MAX_VALUE must never overflow signed long in tryReserve() or in the share of the decode pages.
            try (PerQueryMemoryTrackerProvider provider = newProvider(4_096, 0, 0)) {
                final MemoryTracker t = provider.acquire(SEC, 2, MemoryTrackerWorkload.QUERY);
                long block = 0;
                try {
                    block = Unsafe.malloc(256, MemoryTag.NATIVE_DEFAULT, t);
                    try {
                        Unsafe.malloc(Long.MAX_VALUE - 64, MemoryTag.NATIVE_DEFAULT, t);
                        Assert.fail("huge allocation must be rejected without signed overflow");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    }
                    Assert.assertEquals(256, t.getUsed());
                    final QueryBudget b = t.getBudget();
                    final QueryBudget.Handle driver = decodeDriver(b);
                    Assert.assertFalse(b.reserveDecodePages(driver, Long.MAX_VALUE - 64, false, false, true, null));
                    Assert.assertEquals(0, driver.getBytes());
                    b.unregister(driver);
                } finally {
                    Unsafe.free(block, 256, MemoryTag.NATIVE_DEFAULT, t);
                    t.close();
                }
            }

            // 3. FIFO order + exception safety + concurrent re-enqueue safety in wakeCapacityWaiters().
            try (PerQueryMemoryTrackerProvider provider = newProvider(16_000, 0, 0)) {
                final MemoryTracker t = provider.acquire(SEC, 3, MemoryTrackerWorkload.QUERY);
                try {
                    final QueryBudget b = t.getBudget();
                    final QueryBudget.Handle g1 = new QueryBudget.Handle(QueryBudget.Kind.GATHER);
                    final QueryBudget.Handle g2 = new QueryBudget.Handle(QueryBudget.Kind.GATHER);
                    b.register(g1);
                    b.register(g2);

                    // Fill ahead share (4_000) to 3_500 -> 500 remaining refuses all waiters.
                    Assert.assertEquals(3_500, b.reserveGatherAhead(g1, 3_500, 3_500, 0, null));
                    final StringSink order = new StringSink();
                    final AtomicInteger failOnce = new AtomicInteger(1);
                    final QueryBudget.CapacityWaiter w0 = () -> {
                        if (b.availableGatherAheadBytes() < 3_000) {
                            return true;
                        }
                        Assert.assertEquals(3_000, b.reserveGatherAhead(g1, 3_000, 3_000, 0, null));
                        order.put('0');
                        return false;
                    };
                    final QueryBudget.CapacityWaiter w1 = () -> {
                        if (failOnce.getAndDecrement() > 0) {
                            throw new RuntimeException("boom");
                        }
                        if (b.availableGatherAheadBytes() < 1_000) {
                            return true;
                        }
                        Assert.assertEquals(1_000, b.reserveGatherAhead(g2, 1_000, 1_000, 0, null));
                        order.put('1');
                        return false;
                    };
                    final QueryBudget.CapacityWaiter w2 = () -> {
                        if (b.availableGatherAheadBytes() < 1_000) {
                            return true;
                        }
                        order.put('2');
                        return false;
                    };
                    Assert.assertEquals(-1, b.reserveGatherAhead(g1, 3_000, 3_000, 0, w0));
                    Assert.assertEquals(-1, b.reserveGatherAhead(g2, 3_000, 3_000, 0, w1));
                    Assert.assertEquals(-1, b.reserveGatherAhead(g2, 1_000, 1_000, 0, w2));

                    // First wake: w0 stays queued, w1 throws, w2 is unvisited -> all survive in FIFO order.
                    try {
                        b.wakeCapacityWaiters();
                        Assert.fail("expected RuntimeException");
                    } catch (RuntimeException expected) {
                        Assert.assertEquals("boom", expected.getMessage());
                    }
                    // Release 3_500 -> 4_000 available: w0 takes 3_000, w1 takes 1_000, w2 sees 0 and stays queued.
                    Assert.assertTrue(b.changeGatherAhead(g1, -3_500));
                    b.wakeCapacityWaiters();
                    TestUtils.assertEquals("01", order);

                    // Release 1_000 -> wakes remaining w2.
                    Assert.assertTrue(b.changeGatherAhead(g2, -1_000));
                    b.wakeCapacityWaiters();
                    TestUtils.assertEquals("012", order);

                    b.changeGatherAhead(g1, -3_000);
                    b.unregister(g1);
                    b.unregister(g2);
                } finally {
                    t.close();
                }
            }
        });
    }

    @Test
    public void testBudgetUnderResourceGroupHierarchyAndDynamicLimitUpdate() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long groupBlock = Unsafe.malloc(Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
            final long processBlock = Unsafe.malloc(Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
            Vect.memset(groupBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
            Vect.memset(processBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
            final ResourceMemoryTestTracker rg = new ResourceMemoryTestTracker();
            boolean isBound = false;
            try {
                // Only group limit (16_000) is active; queryLimit == 0.
                Unsafe.putLongVolatile(groupBlock + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, 16_000L);
                Unsafe.putLongVolatile(processBlock + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, 32_000L);
                rg.bindResourceMemory(groupBlock, processBlock);
                isBound = true;

                final QueryBudget b = rg.getBudget();
                final QueryBudget.Handle writers = new QueryBudget.Handle(QueryBudget.Kind.BATCH_WRITERS).withWriters(2);
                final QueryBudget.Handle gather = new QueryBudget.Handle(QueryBudget.Kind.GATHER);
                b.register(writers);
                b.register(gather);

                // Shares follow effective limit (16_000) even when queryLimit == 0.
                Assert.assertEquals(1_000, b.getBatchByteLimit());
                Assert.assertEquals(4_000, b.getGatherByteLimit());

                // Dynamic query limit tightening to 8_000 recomputes cached shares immediately via onLimitUpdated().
                rg.updateLimit(groupBlock, 8_000L);
                Assert.assertEquals(500, b.getBatchByteLimit());
                Assert.assertEquals(2_000, b.getGatherByteLimit());

                // An allocation past the limit of the group fails at once and charges nothing.
                Unsafe.putLongVolatile(groupBlock + Unsafe.MEMORY_TRACKER_USED_OFFSET, 6_000L);
                try {
                    Unsafe.malloc(1024 * 1024, MemoryTag.NATIVE_DEFAULT, rg);
                    Assert.fail("expected the limit of the group to reject the allocation");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                }
                Assert.assertEquals(6_000L, Unsafe.getLongVolatile(groupBlock + Unsafe.MEMORY_TRACKER_USED_OFFSET));
                Assert.assertEquals(0, rg.getUsed());
                Unsafe.putLongVolatile(groupBlock + Unsafe.MEMORY_TRACKER_USED_OFFSET, 0L);

                b.unregister(gather);
                b.unregister(writers);
                b.reset();

                rg.detachAndClearResourceMemory();
                isBound = false;
                rg.destroy();
                Assert.assertEquals(0, rg.getLimit());
                Assert.assertEquals(0, rg.getUsed());
                Assert.assertEquals(0, rg.getEffectiveLimit());
                Assert.assertEquals(Long.MAX_VALUE, rg.getAvailableBytes());
                Assert.assertFalse(rg.hasLimit());
            } finally {
                if (isBound) {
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
    public void testBudgetDynamicLimitRemovalWakesTheWaiters() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long groupBlock = Unsafe.calloc(Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
            final long processBlock = Unsafe.calloc(Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
            final ResourceMemoryTestTracker rg = new ResourceMemoryTestTracker();
            boolean isBound = false;
            try {
                // Initial tight limit: 16_000 bytes (query-only via Resource Group).
                rg.setLimit(16_000);
                rg.bindResourceMemory(groupBlock, processBlock);
                isBound = true;
                Assert.assertTrue(rg.hasLimit());
                Assert.assertEquals(16_000, rg.getEffectiveLimit());

                final QueryBudget b = rg.getBudget();
                final QueryBudget.Handle gather = new QueryBudget.Handle(QueryBudget.Kind.GATHER);
                final QueryBudget.Handle head = decodeDriver(b);
                final QueryBudget.Handle ahead = decodeDriver(b);
                b.register(gather);

                // Park both a gather waiter and a decode-page waiter while the limit is tight.
                Assert.assertTrue(b.reserveDecodePages(head, 8_000, true, false, true, null));
                Assert.assertEquals(4_000, b.reserveGatherAhead(gather, 1_000, 4_000, 0, null));
                final AtomicInteger gatherWakes = new AtomicInteger();
                final AtomicInteger pageWakes = new AtomicInteger();
                final QueryBudget.CapacityWaiter gatherWaiter = () -> {
                    if (b.availableGatherAheadBytes() >= 5_000) {
                        gatherWakes.incrementAndGet();
                        return false;
                    }
                    return true;
                };
                final QueryBudget.CapacityWaiter pageWaiter = () -> {
                    if (b.availableDecodePageBytes(false) >= 10_000) {
                        pageWakes.incrementAndGet();
                        return false;
                    }
                    return true;
                };
                Assert.assertEquals(-1, b.reserveGatherAhead(gather, 5_000, 5_000, 0, gatherWaiter));
                Assert.assertFalse(b.reserveDecodePages(ahead, 10_000, false, false, true, pageWaiter));
                Assert.assertEquals(0, gatherWakes.get());
                Assert.assertEquals(0, pageWakes.get());

                // Dynamically remove the Resource Group limit (16_000 -> 0): onLimitUpdated wakes both waiters with
                // unlimited capacity, and limit==0 paths stay consistent without underflow.
                rg.updateLimit(groupBlock, 0);
                Assert.assertEquals(0, rg.getEffectiveLimit());
                Assert.assertTrue(rg.hasLimit());
                Assert.assertEquals(1, gatherWakes.get());
                Assert.assertEquals(1, pageWakes.get());
                Assert.assertTrue(b.canKeepDecodePages(ahead, false, false));
                Assert.assertEquals(5_000, b.reserveGatherAhead(gather, 1_000, 5_000, 0, null));
                Assert.assertEquals(9_000, b.getGatherAheadBytes());
                // reserveDecodePages still tracks driver.bytes even when limit==0 so releaseDecodePages never underflows.
                Assert.assertTrue(b.reserveDecodePages(ahead, 10_000, false, false, true, null));
                Assert.assertEquals(18_000, b.getDecodePageBytes());
                b.changeGatherAhead(gather, -9_000);
                b.releaseDecodePages(head, 8_000);
                b.releaseDecodePages(ahead, 10_000);
                Assert.assertEquals(0, b.getGatherAheadBytes());
                Assert.assertEquals(0, b.getDecodePageBytes());

                b.unregister(ahead);
                b.unregister(head);
                b.unregister(gather);
                b.reset();

                rg.detachAndClearResourceMemory();
                isBound = false;
                rg.destroy();
            } finally {
                if (isBound) {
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
    public void testFrameAdmissionPagesNotMeasuredYetAreTheHeadsOrASoleDriversOnly() throws Exception {
        // pages whose size a driver measures only as it decodes them, as the frames of a frame lookup before the execution
        // measured them, only the head or a driver alone among those that hold pages may take, however few, and they
        // leave no room for their size beside a head
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(1_000, 0, 0)) {
                final MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                try {
                    final QueryBudget b = t.getBudget();
                    final AtomicInteger wakes = new AtomicInteger();
                    final QueryBudget.CapacityWaiter waiter = () -> {
                        wakes.incrementAndGet();
                        return false;
                    };
                    final QueryBudget.Handle head = decodeDriver(b);
                    final QueryBudget.Handle ahead = decodeDriver(b);
                    final QueryBudget.Handle other = decodeDriver(b);
                    // a driver that is not the head waits, though 10 bytes fit within half the limit
                    Assert.assertFalse(b.reserveDecodePages(ahead, 10, false, false, false, waiter));
                    Assert.assertEquals(0, b.getDecodePageBytes());
                    // the head takes 400 bytes and keeps no room for them: a driver ahead of the head takes 50 measured
                    // bytes beside them, 400 + 50 + 50 <= 500, where a unit of 400 would leave it no room
                    Assert.assertTrue(b.reserveDecodePages(head, 400, true, false, false, null));
                    Assert.assertTrue(b.reserveDecodePages(ahead, 50, false, false, true, null));
                    Assert.assertEquals(450, b.getDecodePageBytes());
                    // a driver of a delivery without a head takes them alone only
                    Assert.assertFalse(b.reserveDecodePages(other, 10, false, true, false, waiter));
                    Assert.assertTrue(b.releaseDecodePages(head, 400));
                    Assert.assertTrue(b.releaseDecodePages(ahead, 50));
                    b.wakeCapacityWaiters();
                    Assert.assertEquals(1, wakes.get());
                    Assert.assertTrue(b.reserveDecodePages(other, 600, false, true, false, null));
                    Assert.assertFalse(b.reserveDecodePages(head, 10, false, true, false, null));
                    Assert.assertFalse(b.releaseDecodePages(other, 600));
                    b.unregister(head);
                    b.unregister(ahead);
                    b.unregister(other);
                } finally {
                    t.close();
                }
            }
        });
    }

    @Test
    public void testBudgetWaiterThatWaitsAgainParksAgainAndWakesOnceMemoryIsFree() throws Exception {
        // a waiter that asks again while it is queued parks again, keeps its one place and wakes once the memory it asked
        // for is free
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(16_000, 0, 0)) {
                final MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                final QueryBudget b = t.getBudget();
                final QueryBudget.Handle gather = new QueryBudget.Handle(QueryBudget.Kind.GATHER);
                b.register(gather);
                // past a quarter of the limit 2_000 stay free, and the waiter wants 3_000
                long held = Unsafe.malloc(10_000, MemoryTag.NATIVE_DEFAULT, t);
                try {
                    final AtomicInteger beforeWaits = new AtomicInteger();
                    final AtomicInteger wakes = new AtomicInteger();
                    final QueryBudget.CapacityWaiter waiter = new QueryBudget.CapacityWaiter() {
                        @Override
                        public void beforeWait() {
                            beforeWaits.incrementAndGet();
                        }

                        @Override
                        public boolean onCapacityReleased() {
                            if (b.availableGatherAheadBytes() >= 3_000) {
                                wakes.incrementAndGet();
                                return false;
                            }
                            return true;
                        }
                    };
                    Assert.assertEquals(-1, b.reserveGatherAhead(gather, 3_000, 4_000, 0, waiter));
                    Assert.assertEquals(-1, b.reserveGatherAhead(gather, 3_000, 4_000, 0, waiter));
                    Assert.assertEquals(2, beforeWaits.get());
                    b.wakeCapacityWaiters();
                    Assert.assertEquals(0, wakes.get());
                    held = Unsafe.free(held, 10_000, MemoryTag.NATIVE_DEFAULT, t);
                    b.wakeCapacityWaiters();
                    b.wakeCapacityWaiters();
                    Assert.assertEquals(1, wakes.get());
                } finally {
                    budgetFixUnregisterGather(b, gather);
                    Unsafe.free(held, 10_000, MemoryTag.NATIVE_DEFAULT, t);
                    t.close();
                }
            }
        });
    }

    @Test
    public void testBudgetPoolKeepsTheBatchesInFlight() throws Exception {
        // of a limit of 1,600 the batches of the writers share 200. The pool of 2 of 4 writers keeps the batches of both and
        // of their consumer, 3 * 50, that of all 4 an eighth of the limit, and either nothing once less than a quarter of the
        // limit is free. A single writer, which shares with none, keeps its eighth even then
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(1_600, 0, 0)) {
                final MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                long held = 0;
                try {
                    final QueryBudget b = t.getBudget();
                    final QueryBudget.Handle writers = new QueryBudget.Handle(QueryBudget.Kind.BATCH_WRITERS).withWriters(4);
                    b.register(writers);
                    Assert.assertTrue(b.canPoolBatches(150, 2));
                    Assert.assertFalse(b.canPoolBatches(151, 2));
                    Assert.assertTrue(b.canPoolBatches(200, 4));
                    Assert.assertFalse(b.canPoolBatches(201, 4));
                    held = Unsafe.malloc(1_200, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertTrue(b.canPoolBatches(200, 4));
                    held = Unsafe.realloc(held, 1_200, 1_201, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertFalse(b.canPoolBatches(1, 4));
                    b.unregister(writers);
                    Assert.assertTrue(b.canPoolBatches(200, 1));
                    Assert.assertFalse(b.canPoolBatches(201, 1));
                } finally {
                    if (held != 0) {
                        Unsafe.free(held, 1_201, MemoryTag.NATIVE_DEFAULT, t);
                    }
                    t.close();
                }
            }
            // without a limit the pool bounds itself
            try (PerQueryMemoryTrackerProvider provider = newProvider(0, 0, 0)) {
                final MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                try {
                    Assert.assertTrue(t.getBudget().canPoolBatches(Long.MAX_VALUE, 4));
                } finally {
                    t.close();
                }
            }
        });
    }

    @Test
    public void testFrameKeepPagesStayWithADriverWithinItsShare() throws Exception {
        // a driver that goes straight on to its next morsel keeps the pages of its frames within the share a new request
        // for them would find: half the limit, 500, beside the others and one more unit. The head and a driver that is
        // alone keep them past it, and nobody does once the query has no room for one more decode
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(1_000, 0, 0)) {
                final MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                long held = 0;
                try {
                    final QueryBudget b = t.getBudget();
                    final QueryBudget.Handle driver = decodeDriver(b);
                    final QueryBudget.Handle other = decodeDriver(b);
                    Assert.assertTrue(b.reserveDecodePages(driver, 200, false, false, true, null));
                    // 100 + 200 + 200 <= 500
                    Assert.assertTrue(b.reserveDecodePages(other, 100, true, false, true, null));
                    Assert.assertTrue(b.canKeepDecodePages(driver, false, false));
                    // 101 + 200 + 200 > 500
                    Assert.assertTrue(b.reserveDecodePages(other, 101, true, false, true, null));
                    Assert.assertFalse(b.canKeepDecodePages(driver, false, false));
                    Assert.assertFalse(b.canKeepDecodePages(driver, false, true));
                    Assert.assertTrue(b.canKeepDecodePages(driver, true, false));
                    // alone, with a unit of 300: 300 + 300 > 500
                    b.releaseDecodePages(other, 101);
                    Assert.assertTrue(b.reserveDecodePages(driver, 300, false, true, true, null));
                    Assert.assertFalse(b.canKeepDecodePages(driver, false, false));
                    Assert.assertTrue(b.canKeepDecodePages(driver, false, true));
                    // the query has room for one more unit, and then a byte less
                    held = Unsafe.malloc(700, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertTrue(b.canKeepDecodePages(driver, true, true));
                    held = Unsafe.realloc(held, 700, 701, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertFalse(b.canKeepDecodePages(driver, true, true));
                    held = Unsafe.free(held, 701, MemoryTag.NATIVE_DEFAULT, t);
                    Assert.assertEquals(300, driver.getBytes());
                    b.releaseDecodePages(driver, 300);
                    b.unregister(driver);
                    b.unregister(other);
                } finally {
                    Unsafe.free(held, 701, MemoryTag.NATIVE_DEFAULT, t);
                    t.close();
                }
            }
        });
    }

    @Test
    public void testFrameKeepWakeServesWaitersInOrderAndOnlyWhatFits() throws Exception {
        // a release of decode pages wakes the drivers that wait for them in the order they began to wait, as long as
        // their pages fit the share of half of 2_000 beside a unit of 300 and the pages the wake promised the drivers
        // it woke before. Three drivers wait for 300 bytes each while three of the head hold 900: a release to 600 wakes
        // none, a release to 300 the first, whose pages fill the share for the second, and a release during the wake, by
        // the first driver, has the waking thread wake again, which serves the second. The third waits on
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(2_000, 0, 0)) {
                final MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                try {
                    final QueryBudget b = t.getBudget();
                    final StringSink woken = new StringSink();
                    final ObjList<QueryBudget.Handle> heads = new ObjList<>();
                    final ObjList<QueryBudget.Handle> drivers = new ObjList<>();
                    final ObjList<QueryBudget.CapacityWaiter> waiters = new ObjList<>();
                    for (int i = 0; i < 3; i++) {
                        heads.add(decodeDriver(b));
                        drivers.add(decodeDriver(b));
                        final int index = i;
                        waiters.add(() -> {
                            if (b.availableDecodePageBytes(false) < 300) {
                                return true;
                            }
                            woken.put(index);
                            if (index == 0) {
                                // the first driver takes its pages, and the head lets go of its last 300
                                Assert.assertTrue(b.reserveDecodePages(drivers.getQuick(0), 300, false, false, true, null));
                                Assert.assertTrue(b.releaseDecodePages(heads.getQuick(2), 300));
                                b.wakeCapacityWaiters();
                            } else if (index == 1) {
                                Assert.assertTrue(b.reserveDecodePages(drivers.getQuick(1), 300, false, false, true, null));
                            }
                            return false;
                        });
                    }
                    for (int i = 0; i < 3; i++) {
                        Assert.assertTrue(b.reserveDecodePages(heads.getQuick(i), 300, true, false, true, null));
                    }
                    for (int i = 0; i < 3; i++) {
                        Assert.assertFalse(b.reserveDecodePages(drivers.getQuick(i), 300, false, false, true, waiters.getQuick(i)));
                    }
                    // 600 + 300 + 300 > 1_000
                    Assert.assertTrue(b.releaseDecodePages(heads.getQuick(0), 300));
                    b.wakeCapacityWaiters();
                    TestUtils.assertEquals("", woken);
                    // 300 + 300 + 300 <= 1_000 for the first, and with its 300 promised not for the second
                    Assert.assertTrue(b.releaseDecodePages(heads.getQuick(1), 300));
                    b.wakeCapacityWaiters();
                    TestUtils.assertEquals("01", woken);
                    Assert.assertEquals(600, b.getDecodePageBytes());
                    b.releaseDecodePages(drivers.getQuick(0), 300);
                    b.releaseDecodePages(drivers.getQuick(1), 300);
                    b.cancelCapacityWait(waiters.getQuick(2));
                    for (int i = 0; i < 3; i++) {
                        b.unregister(heads.getQuick(i));
                        b.unregister(drivers.getQuick(i));
                    }
                } finally {
                    t.close();
                }
            }
        });
    }

    @Test
    public void testNativeCodeNamesTheWorkloadLikeJava() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int tag = MemoryTag.NATIVE_DEFAULT;
            try (PerQueryMemoryTrackerProvider provider = newProvider(0, 0, 0)) {
                long queryId = 11;
                // the tracker comes from the pool from the second workload on, with the native allocator of the first
                for (MemoryTrackerWorkload workload : MemoryTrackerWorkload.values()) {
                    final MemoryTracker t = provider.acquire(SEC, ++queryId, workload);
                    final long ptr = Unsafe.malloc(512, tag, t);
                    try {
                        Unsafe.putLongVolatile(t.nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, 513);
                        NativePipelines.create(Unsafe.getNativeAllocator(tag, t));
                        Assert.fail("expected CairoException on per-query breach");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                        final String message = e.getFlyweightMessage().toString();
                        final Matcher size = Pattern.compile("size=(\\d+)").matcher(message);
                        Assert.assertTrue(message, size.find());
                        final String expected = "query memory limit exceeded [workload=" + workload + ", queryId=" + queryId
                                + ", scope=query, limit=513, used=512, size=" + size.group(1) + ", memoryTag=" + tag + ']';
                        Assert.assertEquals("native pipeline: " + expected, message);
                        try {
                            Unsafe.malloc(Long.parseLong(size.group(1)), tag, t);
                            Assert.fail("expected CairoException on per-query breach");
                        } catch (CairoException java) {
                            TestUtils.assertEquals(expected, java.getFlyweightMessage());
                        }
                        Assert.assertEquals(512, t.getUsed());
                    } finally {
                        Unsafe.free(ptr, 512, tag, t);
                        t.close();
                    }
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
    public void testOwnerCloseIsIdempotentAndRetainedReferencesOutliveIt() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(1024, 0, 0)) {
                final MemoryTracker owned = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                owned.close();
                owned.close();
                Assert.assertEquals(1, provider.getPooledCount());
                Assert.assertFalse(owned.tryRetain());

                final MemoryTracker retained = provider.acquire(SEC, 2, MemoryTrackerWorkload.QUERY);
                Assert.assertSame(owned, retained);
                Assert.assertEquals(0, provider.getPooledCount());
                Assert.assertThrows(IllegalStateException.class, retained::releaseRetained);
                Assert.assertTrue(retained.tryRetain());
                Assert.assertTrue(retained.tryRetain());
                retained.close();
                // a repeated owner close must not release a reference a holder still has
                retained.close();
                Assert.assertEquals(0, provider.getPooledCount());
                retained.releaseRetained();
                Assert.assertEquals(0, provider.getPooledCount());
                Assert.assertTrue(retained.tryRetain());
                retained.releaseRetained();
                retained.releaseRetained();
                Assert.assertEquals(1, provider.getPooledCount());
                Assert.assertThrows(IllegalStateException.class, retained::releaseRetained);
                Assert.assertFalse(retained.tryRetain());
                retained.close();
                Assert.assertEquals(1, provider.getPooledCount());

                final MemoryTracker first = provider.acquire(SEC, 3, MemoryTrackerWorkload.QUERY);
                final MemoryTracker second = provider.acquire(SEC, 4, MemoryTrackerWorkload.QUERY);
                Assert.assertNotSame(first, second);
                first.close();
                second.close();
                Assert.assertEquals(2, provider.getPooledCount());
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
    public void testQueryBudgetResetCountsOutTheConsumersAQueryLeftRegistered() throws Exception {
        // a query whose consumers did not all unregister, or kept what they held, fails the reset of its budget as the
        // tracker returns to its pool, and the next query of the pooled tracker still starts with whole shares: a stale
        // writer or gather would shrink every share of the queries that follow
        TestUtils.assertMemoryLeak(() -> {
            try (PerQueryMemoryTrackerProvider provider = newProvider(16_000, 0, 0)) {
                final MemoryTracker t = provider.acquire(SEC, 1, MemoryTrackerWorkload.QUERY);
                final QueryBudget b = t.getBudget();
                final QueryBudget.Handle writers = new QueryBudget.Handle(QueryBudget.Kind.BATCH_WRITERS);
                final QueryBudget.Handle gather = new QueryBudget.Handle(QueryBudget.Kind.GATHER);
                final QueryBudget.Handle driver = decodeDriver(b);
                b.register(writers.withWriters(4));
                b.register(gather);
                Assert.assertEquals(500, b.getBatchByteLimit());
                Assert.assertEquals(1_000, b.reserveGatherAhead(gather, 1_000, 1_000, 0, () -> false));
                Assert.assertTrue(b.reserveDecodePages(driver, 3_000, true, false, true, null));
                // Refuse a large gather reservation so one waiter is queued on the budget before reset
                Assert.assertEquals(-1, b.reserveGatherAhead(gather, 4_000, 4_000, 0, () -> false));
                try {
                    t.close();
                    Assert.fail();
                } catch (AssertionError e) {
                    TestUtils.assertContains(e.getMessage(), "budget reset with consumers [handles=3, waiters=1]");
                }
                Assert.assertNull(writers.getBudget());
                Assert.assertNull(driver.getBudget());
                Assert.assertEquals(0, gather.getBytes());
                Assert.assertEquals(0, driver.getBytes());
                final MemoryTracker next = provider.acquire(SEC, 2, MemoryTrackerWorkload.QUERY);
                try {
                    Assert.assertSame(t, next);
                    Assert.assertEquals(0, b.getBatchByteLimit());
                    Assert.assertEquals(0, b.getGatherByteLimit());
                    Assert.assertEquals(0, b.getGatherAheadBytes());
                    Assert.assertEquals(0, b.getDecodePageBytes());
                    b.register(writers.withWriters(1));
                    b.register(gather);
                    Assert.assertEquals(2_000, b.getBatchByteLimit());
                    Assert.assertEquals(4_000, b.getGatherByteLimit());
                    // the whole quarter is free ahead of the heads
                    Assert.assertEquals(4_000, b.reserveGatherAhead(gather, 4_000, 4_000, 0, () -> false));
                    b.changeGatherAhead(gather, -4_000);
                    b.unregister(writers);
                    b.unregister(gather);
                } finally {
                    next.close();
                }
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

    /**
     * Unregisters exchange {@code gather} from {@code budget} when it is registered, once it let go of what it holds
     * ahead of its head, so that the budget resets clean however a test ended.
     */
    private static void budgetFixUnregisterGather(QueryBudget budget, QueryBudget.Handle gather) {
        if (gather.getBudget() == budget) {
            budget.changeGatherAhead(gather, -gather.getBytes());
            budget.unregister(gather);
        }
    }

    /**
     * Unregisters {@code handle}, a consumer that holds nothing ahead of a head, from {@code budget} when it is
     * registered, so that the budget resets clean however a test ended.
     */
    private static void budgetFixUnregister(QueryBudget budget, QueryBudget.Handle handle) {
        if (handle.getBudget() == budget) {
            budget.unregister(handle);
        }
    }

    /**
     * A driver of the query that reserves decode pages, registered with {@code budget}.
     */
    private static QueryBudget.Handle decodeDriver(QueryBudget budget) {
        final QueryBudget.Handle driver = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER);
        budget.register(driver);
        return driver;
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
