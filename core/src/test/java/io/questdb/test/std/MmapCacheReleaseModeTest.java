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

import io.questdb.cairo.vm.MemoryCMRImpl;
import io.questdb.std.Files;
import io.questdb.std.MmapCache;
import io.questdb.std.Unsafe;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.List;

@RunWith(Parameterized.class)
public class MmapCacheReleaseModeTest extends AbstractMmapCacheTest {
    @Parameterized.Parameter
    public boolean isAsync;

    @Parameterized.Parameters(name = "async={0}")
    public static List<Boolean> data() {
        return List.of(false, true);
    }

    @Test
    public void testAdoptWithSynchronousCleanup() throws Exception {
        withFile(isAsync, (file, path, fd) -> {
            final LinuxCalls calls = new LinuxCalls();
            final MmapCache cache = newCache(calls);
            final int osFd = Files.toOsFd(fd);
            final long before = mapped();
            final long size = GROWN + 1;
            put(file, size - 1, 77);
            final long original = cache.cacheMmap(osFd, 1, LEN, 0, Files.MAP_RO_GROW, CREATOR);
            split(original);
            final long current = cache.cacheMmap(osFd, 1, size, 0, Files.MAP_RO_GROW, READER);
            if (isAsync) {
                for (int i = 0; i < 2; i++) {
                    final long small = cache.cacheMmap(osFd, 2 + i, PAGE, 0, Files.MAP_RO_GROW, READER);
                    cache.unmap(small, PAGE, READER);
                }
            }
            final long adopted = cache.mremap(osFd, 1, original, LEN, size, 0, Files.MAP_RO_GROW, CREATOR);
            try {
                Assert.assertEquals(current, adopted);
                Assert.assertEquals(before, mapped());
                Assert.assertEquals(isAsync, cache.asyncMunmap());
                Assert.assertEquals(1, calls.adviceCount);
                Assert.assertEquals(original, calls.advisedAddress);
                Assert.assertEquals(LEN, calls.advisedLength);
                Assert.assertEquals(77, Unsafe.getByte(adopted + size - 1));
            } finally {
                cache.unmap(adopted, size, CREATOR);
                cache.unmap(current, size, READER);
                cache.asyncMunmap();
            }
            Assert.assertEquals(2, calls.adviceCount);
            Assert.assertEquals(current, calls.advisedAddress);
            Assert.assertEquals(size, calls.advisedLength);
        });
    }

    @Test
    public void testDiscardFollowsLongestView() throws Exception {
        withFile(isAsync, (file, path, fd) -> {
            final LinuxCalls calls = new ReservingLinuxCalls();
            final MmapCache cache = newCache(calls);
            final int osFd = Files.toOsFd(fd);
            final long before = mapped();
            final long length = LEN + 1;
            put(file, LEN, 17);
            final long base = cache.cacheMmap(osFd, 1, LEN, 0, Files.MAP_RO_GROW, CREATOR);
            Assert.assertTrue(base > 0);
            final long capacity = cache.getMappingCapacity(base);
            Assert.assertTrue(capacity > length);
            Assert.assertEquals(base, cache.cacheMmap(osFd, 1, PAGE, 0, Files.MAP_RO_GROW, READER));
            // Simulate extending the first owner's view without a call to the cache.
            Assert.assertEquals(17, Unsafe.getByte(base + LEN));
            cache.unmap(base, length, CREATOR);
            Assert.assertEquals(0, calls.adviceCount);
            Assert.assertEquals(before + capacity, mapped());
            cache.unmap(base, PAGE, READER);
            if (isAsync) {
                Assert.assertEquals(base, cache.cacheMmap(osFd, 1, PAGE, 0, Files.MAP_RO_GROW, READER));
                Assert.assertTrue(cache.asyncMunmap());
                Assert.assertEquals(0, calls.adviceCount);
                cache.unmap(base, PAGE, READER);
                Assert.assertTrue(cache.asyncMunmap());
            }
            Assert.assertEquals(1, calls.adviceCount);
            Assert.assertEquals(length, calls.advisedLength);
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testFailedDiscardStillUnmaps() throws Exception {
        checkFinalDiscard(true);
    }

    @Test
    public void testFailedReservationRetriesOnlyRequestedLength() throws Exception {
        withFile(isAsync, (file, path, fd) -> {
            final long before = mapped();
            final LinuxCalls calls = new ReservingLinuxCalls() {
                @Override
                protected long map(int fd, long length) {
                    if (length == growthCapacity(LEN)) {
                        return super.map(-1, length);
                    }
                    Assert.assertEquals(LEN, length);
                    Assert.assertEquals(growthCapacity(LEN), lastLength);
                    return super.map(fd, length);
                }
            };
            final MmapCache cache = newCache(calls);
            final int osFd = Files.toOsFd(fd);
            final long address = cache.cacheMmap(osFd, 1, LEN, 0, Files.MAP_RO_GROW, CREATOR);
            Assert.assertTrue(address > 0);
            try {
                Assert.assertEquals(LEN, calls.lastLength);
                Assert.assertEquals(before + LEN, mapped());
                Assert.assertEquals(LEN, mappedExtent(address));
                Assert.assertEquals(13, Unsafe.getByte(address + LEN - 1));
            } finally {
                cache.unmap(address, LEN, READER);
                Assert.assertEquals(isAsync, cache.asyncMunmap());
            }
            Assert.assertEquals(1, calls.adviceCount);
            Assert.assertEquals(address, calls.advisedAddress);
            Assert.assertEquals(LEN, calls.advisedLength);
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testFullExtentDiscardAfterLastOwner() throws Exception {
        checkFinalDiscard(false);
    }

    @Test
    public void testGrowByOpeningLongerView() throws Exception {
        withFile(isAsync, (file, path, fd) -> {
            final long before = mapped();
            final long readerBefore = Unsafe.getMemUsedByTag(READER);
            try (View first = new View(fd, LEN, CREATOR)) {
                Assert.assertEquals(before + expectedCapacity(LEN), mapped());
                Assert.assertEquals(LEN, file.length());
                put(file, LEN, 37);
                try (View second = new View(fd, LEN + 1, READER)) {
                    Assert.assertEquals(hasGrowthSupport, first.address == second.address);
                    second.check(LEN, 37);
                    put(file, GROWN - 1, 53);
                    second.resize(GROWN);
                    Assert.assertNotEquals(first.address, second.address);
                    first.check(LEN - 1, 13);
                    second.check(GROWN - 1, 53);
                    Assert.assertEquals(readerBefore + expectedCapacity(GROWN), Unsafe.getMemUsedByTag(READER));
                    Assert.assertEquals(before + expectedCapacity(LEN), mapped());
                }
                Assert.assertTrue(Files.getMmapCache().isSingleUse(first.address));
                Assert.assertEquals(before + expectedCapacity(LEN), mapped());
            }
            Assert.assertEquals(isAsync, Files.getMmapCache().asyncMunmap());
            Assert.assertEquals(before, mapped());
            Assert.assertEquals(readerBefore, Unsafe.getMemUsedByTag(READER));
        });
    }

    @Test
    public void testHistoricalGrowthOnReopen() throws Exception {
        checkHistoricalGrowth(false);
    }

    @Test
    public void testHistoricalGrowthThroughHeader() throws Exception {
        checkHistoricalGrowth(true);
    }

    @Test
    public void testSingleOwnerGrowsAfterPrefixAdvice() throws Exception {
        withFile(isAsync, (file, path, fd) -> {
            final long before = mapped();
            final long readerBefore = Unsafe.getMemUsedByTag(READER);
            final boolean isRevival = isAsync && expectedCapacity(GROWN) > GROWN;
            put(file, GROWN - 1, 41);
            try (View shortView = new View(fd, LEN, CREATOR)) {
                final long newer;
                try (View longView = new View(fd, GROWN, READER)) {
                    newer = longView.address;
                    Assert.assertEquals(expectedCapacity(LEN) < GROWN, shortView.address != longView.address);
                    longView.check(GROWN - 1, 41);
                }
                // The short view is the sole owner. Advice for its entire range now
                // splits a reserved Linux mapping into two VMAs.
                Files.madvise(shortView.address, LEN, Files.POSIX_MADV_SEQUENTIAL);
                put(file, GROWN, 57);
                shortView.resize(GROWN + 1);
                shortView.check(LEN - 1, 13);
                shortView.check(GROWN - 1, 41);
                shortView.check(GROWN, 57);
                Files.getMmapCache().asyncMunmap();
                if (isRevival) {
                    // The released longer view still has room for the new byte.
                    Assert.assertEquals(newer, shortView.address);
                    Assert.assertEquals(before, mapped());
                    Assert.assertEquals(readerBefore + expectedCapacity(GROWN), Unsafe.getMemUsedByTag(READER));
                } else {
                    Assert.assertEquals(before + expectedCapacity(GROWN + 1), mapped());
                    Assert.assertEquals(readerBefore, Unsafe.getMemUsedByTag(READER));
                }
                try (View next = new View(fd, GROWN + 1, READER)) {
                    Assert.assertEquals(shortView.address, next.address);
                    next.check(GROWN, 57);
                }
            }
            Assert.assertEquals(isAsync, Files.getMmapCache().asyncMunmap());
            Assert.assertEquals(before, mapped());
            Assert.assertEquals(readerBefore, Unsafe.getMemUsedByTag(READER));
        });
    }

    @Test
    public void testSingleOwnerGrowsAfterTemporaryView() throws Exception {
        withFile(isAsync, (file, path, fd) -> {
            Files.isMmapGrowthEnabled = false;
            final long before = mapped();
            put(file, GROWN, 67);
            try (View old = new View(fd, LEN, CREATOR)) {
                try (View temporary = new View(fd, GROWN, READER)) {
                    Assert.assertNotEquals(old.address, temporary.address);
                    temporary.check(LEN - 1, 13);
                }
                // In async mode the shorter winner still has a pending eviction hint.
                old.resize(GROWN + 1);
                old.check(GROWN, 67);
                Assert.assertEquals(isAsync, Files.getMmapCache().asyncMunmap());
                Assert.assertEquals(before + GROWN + 1, mapped());
                final long reuse = Files.getMmapReuseCount();
                try (View next = new View(fd, GROWN + 1, READER)) {
                    Assert.assertEquals(old.address, next.address);
                    Assert.assertEquals(reuse + 1, Files.getMmapReuseCount());
                    next.check(GROWN, 67);
                }
            }
            Assert.assertEquals(isAsync, Files.getMmapCache().asyncMunmap());
            Assert.assertEquals(before, mapped());
        });
    }

    private void checkFinalDiscard(boolean hasFailure) throws Exception {
        withFile(isAsync, (file, path, fd) -> {
            final long length = 16_384 * PAGE + 17;
            final long extent = hasFailure ? length : expectedCapacity(length);
            final long before = mapped();
            final class Ranges extends MmapCache.LinuxMmap {
                private long advisedAddress;
                private long advisedLength;
                private int adviceResult;
                private long base;
                private int requests;
                private int unmaps;

                @Override
                protected boolean canReserve(int fd, long proposed) {
                    return !hasFailure && super.canReserve(fd, proposed);
                }

                @Override
                protected int discardRange(long address, long size) {
                    requests++;
                    advisedAddress = address;
                    advisedLength = size;
                    // An unaligned base fails with EINVAL without affecting a live mapping.
                    adviceResult = super.discardRange(hasFailure ? address + 1 : address, size);
                    return adviceResult;
                }

                @Override
                protected int unmap(long address, long size) {
                    Assert.assertTrue(requests > 0);
                    Assert.assertEquals(base, address);
                    Assert.assertEquals(extent, size);
                    unmaps++;
                    return super.unmap(address, size);
                }
            }
            final Ranges calls = new Ranges();
            final MmapCache cache = newCache(calls);
            final int osFd = Files.toOsFd(fd);
            put(file, length - 1, 23);
            final long base = cache.cacheMmap(osFd, 1, length, 0, Files.MAP_RO_GROW, CREATOR);
            Assert.assertTrue(base > 0);
            calls.base = base;
            Assert.assertEquals(before + extent, mapped());
            final long alias = cache.cacheMmap(osFd, 1, PAGE, 0, Files.MAP_RO_GROW, READER);
            Assert.assertEquals(base, alias);
            cache.unmap(base, length, CREATOR);
            Assert.assertEquals(0, calls.requests);
            Assert.assertEquals(11, Unsafe.getByte(alias));
            cache.unmap(alias, PAGE, READER);
            if (isAsync) {
                Assert.assertEquals(0, calls.requests);
                Assert.assertTrue(cache.asyncMunmap());
            }
            Assert.assertEquals(1, calls.requests);
            Assert.assertEquals(base, calls.advisedAddress);
            Assert.assertEquals(length, calls.advisedLength);
            Assert.assertEquals(hasFailure ? -1 : 0, calls.adviceResult);
            Assert.assertEquals(1, calls.unmaps);
            Assert.assertEquals(0, mappedExtent(base));
            Assert.assertEquals(before, mapped());
            Assert.assertEquals(length, file.length());
            file.seek(length - 1);
            Assert.assertEquals(23, file.read());
        });
    }

    private void checkHistoricalGrowth(boolean hasHeader) throws Exception {
        withFile(isAsync, (file, path, fd) -> {
            final CountingFacade ff = new CountingFacade();
            final long before = mapped();
            final long first = LEN + 1;
            final long next = first + PAGE;
            final long capacity = expectedCapacity(first);
            try (MemoryCMRImpl old = new MemoryCMRImpl(); MemoryCMRImpl current = new MemoryCMRImpl()) {
                old.ofColumn(ff, path.$(), 64, CREATOR, -1, false);
                old.extend(LEN);
                final long original = old.addressOf(0);
                Assert.assertEquals(before + LEN, mapped());
                Assert.assertEquals(1, ff.remaps);
                put(file, LEN, 17);
                if (hasHeader) {
                    // A short logical header can share the previous full view.
                    current.ofColumn(ff, path.$(), 64, CREATOR, -1, false);
                    assertView(current, original, 64);
                    current.extend(first);
                } else {
                    current.ofColumn(ff, path.$(), first, CREATOR, -1, false);
                }
                final long address = current.addressOf(0);
                Assert.assertNotEquals(original, address);
                Assert.assertEquals(17, current.getByte(LEN));
                Assert.assertEquals(before + LEN + capacity, mapped());
                assertView(old, original, LEN);
                assertView(current, address, first);
                put(file, next - 1, 23);
                current.extend(next);
                final int remaps = hasHeader ? 2 : 1;
                Assert.assertEquals(capacity >= next ? remaps : remaps + 1, ff.remaps);
                if (capacity >= next) {
                    assertView(current, address, next);
                }
                Assert.assertEquals(23, current.getByte(next - 1));
                assertView(old, original, LEN);
                Assert.assertEquals(13, old.getByte(LEN - 1));
            }
            Assert.assertEquals(isAsync, Files.getMmapCache().asyncMunmap());
            Assert.assertEquals(before, mapped());
        });
    }
}
