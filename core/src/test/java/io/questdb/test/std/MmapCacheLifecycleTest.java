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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.vm.MemoryCMRDetachedImpl;
import io.questdb.cairo.vm.MemoryCMRImpl;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.MemoryTag;
import io.questdb.std.MmapCache;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class MmapCacheLifecycleTest extends AbstractMmapCacheTest {
    @Test
    public void testAdoptNewerMappingAndDrain() throws Exception {
        withFile(true, (file, path, fd) -> {
            final long before = mapped();
            final long bigger = GROWN + 1;
            put(file, bigger - 1, 41);
            try (View old = new View(fd, LEN, CREATOR); View next = new View(fd, LEN, READER)) {
                Assert.assertEquals(before + expectedCapacity(LEN), mapped());
                split(old.address);
                next.resize(bigger);
                Assert.assertNotEquals(old.address, next.address);
                old.check(0, 11);
                next.check(bigger - 1, 41);
                old.resize(bigger);
                Assert.assertEquals(next.address, old.address);
                Assert.assertEquals(before + expectedCapacity(LEN), mapped());
                Assert.assertTrue(Files.getMmapCache().asyncMunmap());
                Assert.assertEquals(before, mapped());
                old.check(bigger - 1, 41);
            }
            Assert.assertTrue(Files.getMmapCache().asyncMunmap());
        });
    }

    @Test
    public void testAdoptWithOtherOwnersAfterNewerViewClosed() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long before = mapped();
            put(file, GROWN, 73);
            try (
                    View old = new View(fd, LEN, CREATOR);
                    View first = new View(fd, LEN, READER);
                    View second = new View(fd, LEN, READER)
            ) {
                split(old.address);
                try (View temporary = new View(fd, GROWN + 1, READER)) {
                    Assert.assertNotEquals(old.address, temporary.address);
                    temporary.check(GROWN, 73);
                }
                first.resize(GROWN + 1);
                second.resize(GROWN + 1);
                Assert.assertNotEquals(old.address, first.address);
                Assert.assertEquals(first.address, second.address);
                Assert.assertEquals(before + expectedCapacity(LEN), mapped());
                Assert.assertTrue(Files.getMmapCache().isSingleUse(old.address));
                old.check(LEN - 1, 13);
                first.check(GROWN, 73);
                second.check(GROWN, 73);
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testAsyncAdviceOnlyOnRetiredFileMapping() throws Exception {
        withFile(true, (file, path, fd) -> {
            final LinuxCalls calls = new LinuxCalls();
            final MmapCache cache = newCache(calls);
            final int osFd = Files.toOsFd(fd);
            final long before = mapped();
            put(file, LEN, 81);
            final long address = cache.cacheMmap(osFd, 1, LEN, 0, Files.MAP_RO_GROW, CREATOR);
            Assert.assertTrue(address > 0);
            cache.unmap(address, LEN, CREATOR);
            final long revived = cache.cacheMmap(osFd, 1, LEN + 1, 0, Files.MAP_RO_GROW, CREATOR);
            try {
                Assert.assertEquals(hasGrowthSupport, address == revived);
                Assert.assertTrue(cache.asyncMunmap());
                Assert.assertEquals(hasGrowthSupport ? 0 : 1, calls.adviceCount);
                Assert.assertEquals(81, Unsafe.getByte(revived + LEN));
            } finally {
                cache.unmap(revived, LEN + 1, CREATOR);
                cache.asyncMunmap();
            }
            Assert.assertEquals(hasGrowthSupport ? 1 : 2, calls.adviceCount);
            Assert.assertEquals(revived, calls.advisedAddress);
            Assert.assertEquals(LEN + 1, calls.advisedLength);
            Assert.assertEquals(before, mapped());

            final long small = cache.cacheMmap(osFd, 1, PAGE, 0, Files.MAP_RO_GROW, CREATOR);
            final long other = cache.cacheMmap(osFd, 2, PAGE, 0, Files.MAP_RO_GROW, CREATOR);
            final long full = cache.cacheMmap(osFd, 3, LEN, 0, Files.MAP_RO_GROW, CREATOR);
            cache.unmap(small, PAGE, CREATOR);
            cache.unmap(other, PAGE, CREATOR);
            cache.unmap(full, LEN, CREATOR);
            // Both slots have pending hints. The caller must release the last view synchronously.
            Assert.assertEquals(before + 2 * PAGE, mapped());
            Assert.assertEquals(full, calls.advisedAddress);
            Assert.assertEquals(LEN, calls.advisedLength);
            Assert.assertTrue(cache.asyncMunmap());
            Assert.assertEquals(hasGrowthSupport ? 2 : 3, calls.adviceCount);
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testConcurrentReaderKeepsItsAddress() throws Exception {
        withFile(false, (file, path, fd) -> {
            final CountDownLatch pinned = new CountDownLatch(1);
            final CountDownLatch grown = new CountDownLatch(1);
            final FutureTask<Long> reader = new FutureTask<>(() -> {
                try (View old = new View(fd, LEN, CREATOR)) {
                    old.check(LEN - 1, 13);
                    pinned.countDown();
                    Assert.assertTrue(grown.await(30, TimeUnit.SECONDS));
                    old.check(0, 11);
                    old.check(LEN - 1, 13);
                    return old.address;
                }
            });
            Thread.ofPlatform().start(reader);
            try {
                Assert.assertTrue(pinned.await(30, TimeUnit.SECONDS));
                try (View writer = new View(fd, LEN, READER)) {
                    put(file, LEN + PAGE, 19);
                    writer.resize(LEN + PAGE + 1);
                    writer.check(LEN + PAGE, 19);
                    grown.countDown();
                    Assert.assertEquals(hasGrowthSupport, writer.address == reader.get(30, TimeUnit.SECONDS));
                }
            } finally {
                grown.countDown();
                reader.get(30, TimeUnit.SECONDS);
            }
        });
    }

    @Test
    public void testConcurrentResizeAndRetireFuzz() throws Exception {
        withFile(true, (file, path, fd) -> {
            final int readers = 4;
            final int threads = readers + 2;
            final int iterations = Integer.getInteger("questdb.fuzz.mmap.iterations", 250);
            final long before = mapped();
            final long readerBefore = Unsafe.getMemUsedByTag(READER);
            final Rnd seeds = TestUtils.generateRandom(LOG);
            final CyclicBarrier start = new CyclicBarrier(threads);
            final CountDownLatch finished = new CountDownLatch(readers);
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final ObjList<Thread> workers = new ObjList<>(threads);
            final LPSZ name = path.$();
            for (int i = 0; i < 8; i++) {
                put(file, end(i) - 1, i + 21);
            }
            for (int i = 0; i < threads; i++) {
                final int lane = i;
                final Rnd rnd = new Rnd(seeds.nextLong(), seeds.nextLong());
                workers.add(Thread.ofPlatform().start(() -> {
                    try {
                        start.await(30, TimeUnit.SECONDS);
                        if (lane < readers) {
                            for (int k = 0; k < iterations; k++) {
                                try (
                                        View pin = new View(fd, LEN, CREATOR);
                                        View view = new View(fd, LEN, READER);
                                        MemoryCMRDetachedImpl column = new MemoryCMRDetachedImpl(FilesFacadeImpl.INSTANCE, name, LEN, READER, true);
                                        MemoryCMRImpl index = new MemoryCMRImpl()
                                ) {
                                    // The historical view may share a larger active mapping.
                                    Assert.assertEquals(LEN, column.size());
                                    Assert.assertEquals(13, column.getByte(LEN - 1));
                                    Assert.assertFalse(column.isMapped(LEN, 1));
                                    for (int move = 0; move < 5; move++) {
                                        final int marker = rnd.nextInt(8);
                                        final long size = end(marker);
                                        view.resize(size);
                                        view.check(size - 1, marker + 21);
                                        view.check(0, 11);
                                        final int other = rnd.nextInt(8);
                                        final long extent = end(other);
                                        Assert.assertTrue(column.tryChangeSize(extent));
                                        Assert.assertTrue(column.isMapped(extent - 1, 1));
                                        Assert.assertFalse(column.isMapped(extent, 1));
                                        Assert.assertEquals(other + 21, column.getByte(extent - 1));
                                        // Alternate a short header and a direct open of the complete value file.
                                        final long prefix = (move & 1) == 0 ? 64 : extent;
                                        index.ofColumn(FilesFacadeImpl.INSTANCE, name, prefix, MemoryTag.MMAP_INDEX_READER, -1, false);
                                        Assert.assertEquals(prefix, index.size());
                                        Assert.assertFalse(index.isMapped(prefix, 1));
                                        index.extend(extent);
                                        Assert.assertEquals(extent, index.size());
                                        Assert.assertEquals(other + 21, index.getByte(extent - 1));
                                        pin.check(LEN - 1, 13);
                                    }
                                }
                            }
                        } else {
                            while (finished.getCount() > 0) {
                                if (!Files.getMmapCache().asyncMunmap()) {
                                    Os.pause();
                                }
                            }
                        }
                    } catch (Throwable th) {
                        failure.compareAndSet(null, th);
                    } finally {
                        if (lane < readers) {
                            finished.countDown();
                        }
                    }
                }));
            }
            for (int i = 0; i < threads; i++) {
                workers.getQuick(i).join();
            }
            Files.getMmapCache().asyncMunmap();
            if (failure.get() != null) {
                throw new AssertionError(failure.get());
            }
            Assert.assertEquals(before, mapped());
            Assert.assertEquals(readerBefore, Unsafe.getMemUsedByTag(READER));
        });
    }

    @Test
    public void testCrossingLeavesNeighbourAndOldReaderIntact() throws Exception {
        withFile(true, (file, path, fd) -> {
            final long before = mapped();
            final long capacity = expectedCapacity(LEN);
            final int osFd = Files.toOsFd(fd);
            final MmapCache cache = newCache(new LinuxCalls());
            final long original = cache.cacheMmap(osFd, 1, LEN, 0, Files.MAP_RO_GROW, CREATOR);
            final long other = cache.cacheMmap(osFd, 2, SPAN, 0, Files.MAP_RO_GROW, CREATOR);
            Assert.assertTrue(original > 0 && other > 0);
            try {
                Assert.assertTrue(other >= original + capacity || other + expectedCapacity(SPAN) <= original);
                put(file, capacity, 47);
                final long alias = cache.cacheMmap(osFd, 1, LEN, 0, Files.MAP_RO_GROW, READER);
                Assert.assertEquals(original, alias);
                final long next = cache.mremap(osFd, 1, alias, LEN, capacity + 1, 0, Files.MAP_RO_GROW, READER);
                Assert.assertTrue(next > 0);
                try {
                    Assert.assertNotEquals(original, next);
                    Assert.assertEquals(47, Unsafe.getByte(next + capacity));
                    Assert.assertEquals(13, Unsafe.getByte(original + LEN - 1));
                    Assert.assertEquals(11, Unsafe.getByte(other));
                } finally {
                    cache.unmap(next, capacity + 1, READER);
                    cache.unmap(original, LEN, CREATOR);
                    cache.asyncMunmap();
                }
                Assert.assertEquals(before + expectedCapacity(SPAN), mapped());
                Assert.assertEquals(11, Unsafe.getByte(other));
            } finally {
                cache.unmap(other, SPAN, CREATOR);
                cache.asyncMunmap();
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testDiscardPreservesHighWaterAcrossSharedShrink() throws Exception {
        withFile(false, (file, path, fd) -> {
            final LinuxCalls calls = new ReservingLinuxCalls();
            final MmapCache cache = newCache(calls);
            final int osFd = Files.toOsFd(fd);
            final long before = mapped();
            put(file, LEN, 17);
            final long base = cache.cacheMmap(osFd, 1, LEN, 0, Files.MAP_RO_GROW, CREATOR);
            Assert.assertTrue(base > 0);
            Assert.assertEquals(base, cache.cacheMmap(osFd, 1, PAGE, 0, Files.MAP_RO_GROW, READER));
            // The first reader has grown locally. Both owners will report a short view on close.
            Assert.assertEquals(base, cache.mremap(osFd, 1, base, LEN + 1, PAGE, 0, Files.MAP_RO_GROW, CREATOR));
            cache.unmap(base, PAGE, CREATOR);
            cache.unmap(base, PAGE, READER);
            Assert.assertEquals(before, mapped());
            Assert.assertEquals(1, calls.adviceCount);
            Assert.assertEquals(LEN + 1, calls.advisedLength);
        });
    }

    @Test
    public void testDiscardStaysWithinMappingOnMismatchedClose() throws Exception {
        withFile(false, (file, path, fd) -> {
            final LinuxCalls calls = new LinuxCalls() {
                @Override
                protected int discardRange(long address, long length) {
                    // Bound this misuse probe even if the implementation passes the wrong range.
                    Assert.assertTrue(length <= lastLength);
                    return super.discardRange(address, length);
                }
            };
            final MmapCache cache = newCache(calls);
            final long before = mapped();
            final long base = cache.cacheMmap(Files.toOsFd(fd), 1, LEN, 0, Files.MAP_RO_GROW, CREATOR);
            Assert.assertTrue(base > 0);
            final long extent = cache.getMappingCapacity(base);
            cache.unmap(base, Long.MAX_VALUE, CREATOR);
            Assert.assertEquals(before, mapped());
            Assert.assertEquals(1, calls.adviceCount);
            Assert.assertEquals(extent, calls.advisedLength);
        });
    }

    @Test
    public void testDiscardThresholdUsesReportedLength() throws Exception {
        withFile(false, (file, path, fd) -> {
            final LinuxCalls calls = new ReservingLinuxCalls();
            final MmapCache cache = newCache(calls);
            final long before = mapped();
            for (long length = SPAN - 1; length <= SPAN + 1; length++) {
                calls.adviceCount = 0;
                final long base = cache.cacheMmap(Files.toOsFd(fd), 1, length, 0, Files.MAP_RO_GROW, CREATOR);
                Assert.assertTrue(base > 0);
                Assert.assertTrue(cache.getMappingCapacity(base) > SPAN);
                cache.unmap(base, length, CREATOR);
                Assert.assertEquals(before, mapped());
                Assert.assertEquals(length >= SPAN ? 1 : 0, calls.adviceCount);
                if (length >= SPAN) {
                    Assert.assertEquals(base, calls.advisedAddress);
                    Assert.assertEquals(length, calls.advisedLength);
                }
            }
        });
    }

    @Test
    public void testFailedAsyncPlacementCanRetry() throws Exception {
        withFile(true, (file, path, fd) -> {
            final long before = mapped();
            Assert.assertEquals(-1, Files.mmap(fd, Long.MAX_VALUE, 0, Files.MAP_RO_GROW, CREATOR));
            final long directory = Files.openRO(path.of(temp.getRoot().getAbsolutePath()).$());
            Assert.assertTrue(directory > -1);
            try {
                Assert.assertEquals(-1, Files.mmap(directory, LEN, 0, Files.MAP_RO_GROW, CREATOR));
            } finally {
                Files.close(directory);
            }
            Assert.assertFalse(Files.getMmapCache().asyncMunmap());
            Assert.assertEquals(before, mapped());
            try (View view = new View(fd, LEN, CREATOR)) {
                view.check(LEN - 1, 13);
                Assert.assertEquals(before + expectedCapacity(LEN), mapped());
            }
            Assert.assertTrue(Files.getMmapCache().asyncMunmap());
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testFailedColumnOpenAndRetry() throws Exception {
        checkFailedColumnOpenAndRetry(true);
    }

    @Test
    public void testFailedColumnOpenAndRetryWithoutGrowth() throws Exception {
        checkFailedColumnOpenAndRetry(false);
    }

    @Test
    public void testFailedGrowthPreservesTheOldView() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long before = mapped();
            try (View old = new View(fd, LEN, CREATOR)) {
                try (View pinned = new View(fd, LEN, READER)) {
                    Assert.assertEquals(-1, Files.mremap(fd, old.address, LEN, Long.MAX_VALUE, 0, Files.MAP_RO_GROW, CREATOR));
                    Assert.assertEquals(before + expectedCapacity(LEN), mapped());
                    pinned.check(LEN - 1, 13);
                    Assert.assertFalse(Files.getMmapCache().isSingleUse(old.address));
                }
                Assert.assertEquals(-1, Files.mremap(fd, old.address, LEN, Long.MAX_VALUE, 0, Files.MAP_RO_GROW, CREATOR));
                Assert.assertEquals(before + expectedCapacity(LEN), mapped());
                old.check(LEN - 1, 13);
                old.resize(PAGE + 1);
                old.check(PAGE, 12);
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testFailedOpenClearsViewAndCanRetry() throws Exception {
        withFile(false, (file, path, fd) -> {
            final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
                @Override
                public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                    throw CairoException.critical(12).put("injected mmap failure");
                }
            };
            final long before = mapped();
            try (MemoryCMRImpl view = growingView(FilesFacadeImpl.INSTANCE, path.$(), LEN, CREATOR)) {
                try {
                    view.of(ff, path.$(), 0, LEN, READER, 0);
                    Assert.fail("expected mapping failure");
                } catch (CairoException e) {
                    Assert.assertEquals(12, e.getErrno());
                    Assert.assertEquals("injected mmap failure", e.getFlyweightMessage().toString());
                }
                Assert.assertEquals(-1, view.getFd());
                Assert.assertEquals(0, view.size());
                Assert.assertEquals(0, view.addressHi());
                Assert.assertFalse(view.isMapped(0, 1));
                Assert.assertEquals(before, mapped());
                view.of(FilesFacadeImpl.INSTANCE, path.$(), 0, PAGE, CREATOR, 0);
                assertView(view, view.addressOf(0), PAGE);
                Assert.assertEquals(11, view.getByte(0));
            }
        });
    }

    @Test
    public void testFailedReservationAndFallbackKeepCurrentGeneration() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long before = mapped();
            final LinuxCalls calls = new ReservingLinuxCalls() {
                @Override
                protected long map(int fd, long length) {
                    if (length == LEN || length == growthCapacity(LEN)) {
                        Assert.assertEquals(length == LEN ? growthCapacity(LEN) : PAGE, lastLength);
                        return super.map(-1, length);
                    }
                    return super.map(fd, length);
                }
            };
            final MmapCache cache = newCache(calls);
            final int osFd = Files.toOsFd(fd);
            final long old = cache.cacheMmap(osFd, 1, PAGE, 0, Files.MAP_RO_GROW, CREATOR);
            Assert.assertTrue(old > 0);
            try {
                Assert.assertEquals(FilesFacade.MAP_FAILED, cache.cacheMmap(osFd, 1, LEN, 0, Files.MAP_RO_GROW, READER));
                Assert.assertEquals(LEN, calls.lastLength);
                Assert.assertEquals(before + PAGE, mapped());
                final long alias = cache.cacheMmap(osFd, 1, PAGE, 0, Files.MAP_RO_GROW, READER);
                try {
                    Assert.assertEquals(old, alias);
                    Assert.assertEquals(11, Unsafe.getByte(alias));
                } finally {
                    cache.unmap(alias, PAGE, READER);
                }
            } finally {
                cache.unmap(old, PAGE, CREATOR);
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testFailedResizeReservationRetriesOnlyRequestedLength() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long before = mapped();
            final LinuxCalls calls = new ReservingLinuxCalls() {
                @Override
                protected long remap(int fd, long address, long previousSize, long newSize) {
                    Assert.assertEquals(growthCapacity(LEN), previousSize);
                    Assert.assertEquals(growthCapacity(GROWN), newSize);
                    return -1;
                }
            };
            final MmapCache cache = newCache(calls);
            final int osFd = Files.toOsFd(fd);
            put(file, GROWN - 1, 49);
            final long old = cache.cacheMmap(osFd, 1, LEN, 0, Files.MAP_RO_GROW, CREATOR);
            Assert.assertTrue(old > 0);
            final long next = cache.mremap(osFd, 1, old, LEN, GROWN, 0, Files.MAP_RO_GROW, CREATOR);
            Assert.assertTrue(next > 0);
            try {
                Assert.assertEquals(49, Unsafe.getByte(next + GROWN - 1));
                Assert.assertEquals(13, Unsafe.getByte(next + LEN - 1));
                Assert.assertEquals(before + GROWN, mapped());
                Assert.assertEquals(GROWN, mappedExtent(next));
            } finally {
                cache.unmap(next, GROWN, CREATOR);
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testFailedSplitReplacementPreservesView() throws Exception {
        withFile(false, (file, path, fd) -> {
            final LinuxCalls calls = new LinuxCalls();
            final MmapCache cache = newCache(calls);
            final int osFd = Files.toOsFd(fd);
            final long before = mapped();
            final long old = cache.cacheMmap(osFd, 1, LEN, 0, Files.MAP_RO_GROW, CREATOR);
            Assert.assertTrue(old > 0);
            put(file, GROWN - 1, 47);
            long address = old;
            long length = LEN;
            try {
                split(old);
                calls.lastLength = 0;
                // Linux ignores the fd in mremap. A replacement mapping needs it.
                Assert.assertEquals(-1, cache.mremap(-1, 1, old, LEN, GROWN, 0, Files.MAP_RO_GROW, CREATOR));
                Assert.assertEquals(GROWN, calls.lastLength);
                Assert.assertEquals(before + expectedCapacity(LEN), mapped());
                Assert.assertEquals(13, Unsafe.getByte(old + LEN - 1));
                final long retry = cache.mremap(osFd, 1, old, LEN, GROWN, 0, Files.MAP_RO_GROW, CREATOR);
                Assert.assertTrue(retry > 0);
                address = retry;
                length = GROWN;
                Assert.assertNotEquals(old, address);
                Assert.assertEquals(47, Unsafe.getByte(address + GROWN - 1));
                Assert.assertTrue(cache.isSingleUse(address));
                Assert.assertEquals(before + expectedCapacity(GROWN), mapped());
            } finally {
                cache.unmap(address, length, CREATOR);
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testFailedUnmapKeepsExtentAndTagForRetry() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long charge = expectedCapacity(GROWN);
            final LinuxCalls calls = new LinuxCalls() {
                private boolean isFirst = true;

                @Override
                protected int unmap(long address, long length) {
                    if (isFirst && length == charge) {
                        isFirst = false;
                        return super.unmap(address + 1, length);
                    }
                    return super.unmap(address, length);
                }
            };
            final MmapCache cache = newCache(calls);
            final int osFd = Files.toOsFd(fd);
            final long before = mapped();
            final long readerBefore = Unsafe.getMemUsedByTag(READER);
            put(file, GROWN - 1, 37);
            final long large = cache.cacheMmap(osFd, 1, GROWN, 0, Files.MAP_RO_GROW, CREATOR);
            Assert.assertTrue(large > 0);
            final long small = cache.cacheMmap(osFd, 1, LEN, 0, Files.MAP_RO_GROW, READER);
            Assert.assertEquals(large, small);
            cache.unmap(large, GROWN, CREATOR);
            assertUnmapFailure(cache, small, LEN, READER, charge, CREATOR);
            Assert.assertEquals(before + charge, mapped());
            Assert.assertEquals(13, Unsafe.getByte(small + LEN - 1));
            Assert.assertEquals(37, Unsafe.getByte(large + GROWN - 1));

            final long current = cache.cacheMmap(osFd, 1, LEN, 0, Files.MAP_RO_GROW, READER);
            Assert.assertTrue(current > 0);
            try {
                Assert.assertNotEquals(small, current);
                cache.unmap(small, LEN, READER);
                Assert.assertEquals(before, mapped());
                Assert.assertEquals(readerBefore + expectedCapacity(LEN), Unsafe.getMemUsedByTag(READER));
                assertUnmapFailure(cache, current + 1, PAGE, READER, PAGE, READER);
                Assert.assertEquals(13, Unsafe.getByte(current + LEN - 1));
                final long alias = cache.cacheMmap(osFd, 1, LEN, 0, Files.MAP_RO_GROW, READER);
                try {
                    Assert.assertEquals(current, alias);
                } finally {
                    cache.unmap(alias, LEN, READER);
                }
            } finally {
                cache.unmap(current, LEN, READER);
            }
            Assert.assertEquals(readerBefore, Unsafe.getMemUsedByTag(READER));
        });
    }

    @Test
    public void testInvalidAsyncReleaseLeavesLiveViewAndConsumerIntact() throws Exception {
        withFile(true, (file, path, fd) -> {
            final long before = mapped();
            try (View live = new View(fd, LEN, CREATOR)) {
                // Linux rejects the unaligned address with EINVAL. The queue
                // must still advance, and the cache must keep the original charge.
                Files.getMmapCache().unmap(live.address + 1, PAGE, CREATOR);
                Assert.assertTrue(Files.getMmapCache().asyncMunmap());
                Assert.assertEquals(before + expectedCapacity(LEN), mapped());
                live.check(0, 11);
                live.check(LEN - 1, 13);
            }
            Assert.assertTrue(Files.getMmapCache().asyncMunmap());
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testRaceDropsOnlyTheUnusedMapping() throws Exception {
        withFile(true, (file, path, fd) -> {
            final CyclicBarrier bothMissed = new CyclicBarrier(2);
            final LinuxCalls calls = new LinuxCalls() {
                @Override
                protected long map(int osFd, long length) {
                    try {
                        // Neither cache miss can publish a result until both have arrived.
                        bothMissed.await(30, TimeUnit.SECONDS);
                    } catch (Exception e) {
                        throw new AssertionError(e);
                    }
                    return super.map(osFd, length);
                }
            };
            final MmapCache cache = newCache(calls);
            final int osFd = Files.toOsFd(fd);
            final long before = mapped();
            final FutureTask<Long> other = new FutureTask<>(() -> cache.cacheMmap(osFd, 1, LEN, 0, Files.MAP_RO_GROW, CREATOR));
            Thread.ofPlatform().start(other);
            final long first = cache.cacheMmap(osFd, 1, LEN, 0, Files.MAP_RO_GROW, CREATOR);
            final long second = other.get(30, TimeUnit.SECONDS);
            try {
                Assert.assertTrue(first > 0);
                Assert.assertEquals(first, second);
                Assert.assertEquals(1, cache.getReuseCount());
                Assert.assertFalse(cache.isSingleUse(first));
                Assert.assertTrue(cache.asyncMunmap());
                Assert.assertEquals(0, calls.adviceCount);
                Assert.assertEquals(13, Unsafe.getByte(second + LEN - 1));
            } finally {
                cache.unmap(first, LEN, CREATOR);
                cache.unmap(second, LEN, CREATOR);
                cache.asyncMunmap();
            }
            Assert.assertEquals(1, calls.adviceCount);
            Assert.assertEquals(first, calls.advisedAddress);
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testRaceLongerMappingPublishesFirst() throws Exception {
        checkRacingLengths(true);
    }

    @Test
    public void testRaceShorterMappingPublishesFirst() throws Exception {
        checkRacingLengths(false);
    }

    @Test
    public void testReviveWithGrowthAndDrain() throws Exception {
        withFile(true, (file, path, fd) -> {
            final long before = mapped();
            final long readerBefore = Unsafe.getMemUsedByTag(READER);
            final long address;
            try (View view = new View(fd, LEN, CREATOR)) {
                address = view.address;
            }
            Assert.assertEquals(before + expectedCapacity(LEN), mapped());
            put(file, LEN + PAGE, 22);
            try (View revived = new View(fd, LEN + PAGE + 1, READER)) {
                Assert.assertEquals(hasGrowthSupport, address == revived.address);
                Assert.assertTrue(Files.getMmapCache().asyncMunmap());
                Assert.assertEquals(before + (hasGrowthSupport ? expectedCapacity(LEN) : 0), mapped());
                Assert.assertEquals(readerBefore + (hasGrowthSupport ? 0 : LEN + PAGE + 1), Unsafe.getMemUsedByTag(READER));
                revived.check(LEN + PAGE, 22);
            }
            Assert.assertTrue(Files.getMmapCache().asyncMunmap());
            Assert.assertEquals(before, mapped());
            Assert.assertEquals(readerBefore, Unsafe.getMemUsedByTag(READER));
        });
    }

    private static void assertUnmapFailure(MmapCache cache, long address, long length, int tag, long extent, int ownerTag) {
        try {
            cache.unmap(address, length, tag);
            Assert.fail("expected unaligned munmap to fail");
        } catch (CairoException e) {
            Assert.assertEquals(22, e.getErrno());
            Assert.assertEquals(
                    "munmap failed [address=" + address + ", len=" + extent + ", memoryTag=" + ownerTag + ']',
                    e.getFlyweightMessage().toString()
            );
        }
    }

    private void checkFailedColumnOpenAndRetry(boolean isGrowthEnabled) throws Exception {
        withFile(false, (file, path, fd) -> {
            Files.isMmapGrowthEnabled = isGrowthEnabled;
            final class FailingFiles extends TestFilesFacadeImpl {
                private boolean hasLength;
                private long mappedFd;
                private long memoryUsed;

                @Override
                public int errno() {
                    return hasLength ? 12 : 5;
                }

                @Override
                public long length(long fd) {
                    return hasLength ? super.length(fd) : -1;
                }

                @Override
                public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                    Assert.assertEquals(Files.MAP_RO_GROW, flags);
                    mappedFd = fd;
                    memoryUsed = Unsafe.getMemUsed();
                    return MAP_FAILED;
                }
            }
            final FailingFiles ff = new FailingFiles();
            final long before = mapped();
            final long readerBefore = Unsafe.getMemUsedByTag(READER);
            try (MemoryCMRImpl view = growingView(FilesFacadeImpl.INSTANCE, path.$(), LEN, CREATOR)) {
                try {
                    view.ofColumn(ff, path.$(), -1, READER, -1, false);
                    Assert.fail("expected length failure");
                } catch (CairoException e) {
                    Assert.assertEquals(5, e.getErrno());
                    Assert.assertEquals("could not get length: " + path, e.getFlyweightMessage().toString());
                }
                Assert.assertEquals(-1, view.getFd());
                Assert.assertEquals(0, view.size());
                Assert.assertEquals(before, mapped());
                ff.hasLength = true;
                try {
                    view.ofColumn(ff, path.$(), -1, READER, -1, true);
                    Assert.fail("expected mmap failure");
                } catch (CairoException e) {
                    Assert.assertEquals(12, e.getErrno());
                    Assert.assertEquals(
                            "could not mmap  [size=" + LEN + ", offset=0, fd=" + ff.mappedFd
                                    + ", memUsed=" + ff.memoryUsed + ", fileLen=" + LEN + ']',
                            e.getFlyweightMessage().toString()
                    );
                }
                Assert.assertEquals(-1, view.getFd());
                Assert.assertEquals(0, view.addressHi());
                Assert.assertEquals(before, mapped());
                Assert.assertEquals(readerBefore, Unsafe.getMemUsedByTag(READER));
                view.ofColumn(FilesFacadeImpl.INSTANCE, path.$(), -1, READER, -1, false);
                assertView(view, view.addressOf(0), LEN);
                Assert.assertEquals(13, view.getByte(LEN - 1));
                Assert.assertEquals(before, mapped());
                Assert.assertEquals(readerBefore + LEN, Unsafe.getMemUsedByTag(READER));
            }
            Assert.assertEquals(readerBefore, Unsafe.getMemUsedByTag(READER));
        });
    }

    private void checkRacingLengths(boolean isLongerFirst) throws Exception {
        withFile(true, (file, path, fd) -> {
            put(file, GROWN - 1, 49);
            final long waitLength = expectedCapacity(isLongerFirst ? LEN : GROWN);
            final long firstSize = isLongerFirst ? GROWN : LEN;
            final long secondSize = isLongerFirst ? LEN : GROWN;
            final CountDownLatch secondMapped = new CountDownLatch(1);
            final CountDownLatch firstPublished = new CountDownLatch(1);
            final LinuxCalls calls = new LinuxCalls() {
                @Override
                protected long map(int osFd, long length) {
                    final long address = super.map(osFd, length);
                    if (length == waitLength) {
                        secondMapped.countDown();
                        try {
                            Assert.assertTrue(firstPublished.await(30, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            throw new AssertionError(e);
                        }
                    }
                    return address;
                }
            };
            final MmapCache cache = newCache(calls);
            final int osFd = Files.toOsFd(fd);
            final long before = mapped();
            final FutureTask<Long> other = new FutureTask<>(() -> cache.cacheMmap(osFd, 1, secondSize, 0, Files.MAP_RO_GROW, CREATOR));
            Thread.ofPlatform().start(other);
            final long first;
            try {
                Assert.assertTrue(secondMapped.await(30, TimeUnit.SECONDS));
                first = cache.cacheMmap(osFd, 1, firstSize, 0, Files.MAP_RO_GROW, CREATOR);
            } finally {
                firstPublished.countDown();
            }
            final long second = other.get(30, TimeUnit.SECONDS);
            Assert.assertTrue(first > 0 && second > 0);
            try {
                Assert.assertEquals(isLongerFirst, first == second);
                Assert.assertEquals(isLongerFirst, cache.asyncMunmap());
                Assert.assertEquals(0, calls.adviceCount);
                Assert.assertEquals(before + expectedCapacity(GROWN) + (isLongerFirst ? 0 : expectedCapacity(LEN)), mapped());
                Assert.assertEquals(13, Unsafe.getByte(first + LEN - 1));
                Assert.assertEquals(13, Unsafe.getByte(second + LEN - 1));
                Assert.assertEquals(49, Unsafe.getByte((isLongerFirst ? first : second) + GROWN - 1));
            } finally {
                cache.unmap(first, firstSize, CREATOR);
                cache.unmap(second, secondSize, CREATOR);
                cache.asyncMunmap();
            }
            Assert.assertEquals(isLongerFirst ? 1 : 2, calls.adviceCount);
            Assert.assertEquals(isLongerFirst ? first : second, calls.advisedAddress);
            Assert.assertEquals(GROWN, calls.advisedLength);
            Assert.assertEquals(before, mapped());
        });
    }

    private static long end(int i) {
        return switch (i) {
            case 0 -> LEN + 1;
            case 1 -> LEN + 2;
            case 2 -> LEN + PAGE;
            case 3 -> LEN + PAGE + 1;
            case 4 -> GROWN - 1;
            case 5 -> GROWN;
            case 6 -> GROWN + 1;
            default -> GROWN + PAGE + 1;
        };
    }
}
