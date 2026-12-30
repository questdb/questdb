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

import io.questdb.ParanoiaState;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.vm.MemoryCMORImpl;
import io.questdb.cairo.vm.MemoryCMRDetachedImpl;
import io.questdb.cairo.vm.MemoryCMRImpl;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.MemoryTag;
import io.questdb.std.MmapCache;
import io.questdb.std.Unsafe;
import org.junit.Assert;
import org.junit.Test;

import java.io.RandomAccessFile;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class MmapCacheGrowthTest extends AbstractMmapCacheTest {
    @Test
    public void testBypassCache() throws Exception {
        withFile(true, (file, path, fd) -> {
            final long before = mapped();
            final long rw = Files.openRW(path.$());
            Assert.assertTrue(rw > -1);
            try {
                for (int i = 0; i < 4; i++) {
                    final long address;
                    switch (i) {
                        case 0 -> address = Files.mmapNoCache(fd, LEN, 0, Files.MAP_RO_GROW, CREATOR);
                        case 1 -> address = Files.mmap(fd, LEN, PAGE, Files.MAP_RO_GROW, CREATOR);
                        case 2 -> address = Files.mmap(rw, LEN, 0, Files.MAP_RW, CREATOR);
                        default -> {
                            Files.FS_CACHE_ENABLED = false;
                            address = Files.mmap(fd, LEN, 0, Files.MAP_RO_GROW, CREATOR);
                        }
                    }
                    Assert.assertTrue(address > 0);
                    Assert.assertEquals(before + LEN, mapped());
                    Assert.assertEquals(0, Files.getMmapCache().getMappingCapacity(address));
                    Assert.assertEquals(i == 1 ? 12 : 11, Unsafe.getByte(address));
                    Files.munmap(address, LEN, CREATOR);
                    Assert.assertTrue(Files.getMmapCache().asyncMunmap());
                    Assert.assertEquals(before, mapped());
                }
            } finally {
                Files.FS_CACHE_ENABLED = true;
                Files.close(rw);
            }
        });
    }

    @Test
    public void testBypassFollowsOpenDescriptorAcrossConfigChange() throws Exception {
        withFile(false, (file, path, fd) -> {
            final AtomicBoolean isBypass = new AtomicBoolean(true);
            final DefaultCairoConfiguration configuration = new DefaultCairoConfiguration(temp.getRoot().getPath()) {
                @Override
                public boolean getBypassWalFdCache() {
                    return isBypass.get();
                }
            };
            final CountingFacade ff = new CountingFacade();
            try (
                    MemoryCMRImpl pinned = growingView(ff, path.$(), LEN, READER);
                    MemoryCMRImpl view = new MemoryCMRImpl(configuration)
            ) {
                view.ofColumn(ff, path.$(), 0, CREATOR, -1, true);
                isBypass.set(false);
                assertCompletesWhileCacheLocked(new FutureTask<>(() -> {
                    view.extend(PAGE);
                    Assert.assertEquals(11, view.getByte(0));
                    view.extend(LEN);
                    return view.getByte(LEN - 1);
                }), 13);
                Assert.assertNotEquals(pinned.addressOf(0), view.addressOf(0));
                Assert.assertEquals(1, ff.remaps);

                view.ofColumn(ff, path.$(), PAGE, CREATOR, -1, true);
                assertView(view, pinned.addressOf(0), PAGE);
                isBypass.set(true);
                view.extend(LEN);
                assertView(view, pinned.addressOf(0), LEN);
                Assert.assertEquals(1, ff.remaps);
            }
        });
    }

    @Test
    public void testBypassedReaderMapsWithoutDescriptorLookup() throws Exception {
        withFile(false, (file, path, fd) -> {
            try (MemoryCMRImpl view = new MemoryCMRImpl(true)) {
                view.ofColumn(FilesFacadeImpl.INSTANCE, path.$(), 0, CREATOR, -1, true);
                assertCompletesWhileFdCacheLocked(new FutureTask<>(() -> {
                    view.extend(PAGE);
                    Assert.assertEquals(11, view.getByte(0));
                    view.extend(LEN);
                    return view.getByte(LEN - 1);
                }), 13);
                Assert.assertEquals(LEN, view.size());
            }
        });
    }

    @Test
    public void testBypassedReaderNeverWaitsForMappingCache() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long before = mapped();
            try (MemoryCMRImpl view = new MemoryCMRImpl(true)) {
                final FutureTask<Byte> read = new FutureTask<>(() -> {
                    view.ofColumn(FilesFacadeImpl.INSTANCE, path.$(), PAGE, CREATOR, -1, true);
                    Assert.assertEquals(11, view.getByte(0));
                    view.extend(LEN);
                    return view.getByte(LEN - 1);
                });
                assertCompletesWhileCacheLocked(read, 13);
                Assert.assertEquals(before + LEN, mapped());
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testCachedPrefixKeepsItsOwnCapacity() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long before = mapped();
            put(file, GROWN - 1, 23);
            final long address = Files.mremap(fd, 0, 0, LEN, 0, Files.MAP_RO, CREATOR);
            Assert.assertTrue(address > 0);
            try (
                    MemoryCMRImpl prefix = growingView(FilesFacadeImpl.INSTANCE, path.$(), PAGE, READER);
                    MemoryCMRImpl larger = growingView(FilesFacadeImpl.INSTANCE, path.$(), GROWN, READER);
                    MemoryCMRImpl separate = new MemoryCMRImpl(true)
            ) {
                separate.ofColumn(FilesFacadeImpl.INSTANCE, path.$(), PAGE, READER, -1, true);
                Assert.assertNotEquals(address, separate.addressOf(0));
                Assert.assertNotEquals(address, larger.addressOf(0));
                assertView(prefix, address, PAGE);
                assertCompletesWhileCacheLocked(new FutureTask<>(() -> {
                    prefix.extend(LEN);
                    return prefix.getByte(LEN - 1);
                }), 13);
                assertView(prefix, address, LEN);
                // Opening the larger view on this thread must not widen the original mapping.
                prefix.extend(GROWN);
                assertView(prefix, larger.addressOf(0), GROWN);
                Assert.assertEquals(23, prefix.getByte(GROWN - 1));
                Assert.assertEquals(13, Unsafe.getByte(address + LEN - 1));
                Assert.assertEquals(PAGE, separate.size());
            } finally {
                Files.munmap(address, LEN, CREATOR);
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testCapacityDoesNotGrantAccess() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long before = mapped();
            final long readerBefore = Unsafe.getMemUsedByTag(READER);
            try (
                    MemoryCMRImpl old = growingView(FilesFacadeImpl.INSTANCE, path.$(), LEN, CREATOR);
                    MemoryCMRImpl current = growingView(FilesFacadeImpl.INSTANCE, path.$(), LEN, READER)
            ) {
                final long start = old.addressOf(0);
                final long capacity = mappedExtent(start);
                Assert.assertEquals(expectedCapacity(LEN), capacity);
                Assert.assertEquals(before + capacity, mapped());
                Assert.assertEquals(readerBefore, Unsafe.getMemUsedByTag(READER));
                Assert.assertEquals(LEN, file.length());
                Assert.assertEquals(start, current.addressOf(0));
                put(file, LEN + PAGE, 49);
                current.extend(LEN + PAGE + 1);
                Assert.assertEquals(capacity > LEN, current.addressOf(0) == start);
                Assert.assertEquals(49, current.getByte(LEN + PAGE));
                assertView(old, start, LEN);
                Assert.assertEquals(0, old.map(LEN, 1));
                Assert.assertEquals(13, old.getByte(LEN - 1));
                Assert.assertEquals(LEN + PAGE + 1, file.length());
            }
            Assert.assertEquals(before, mapped());
            Assert.assertEquals(readerBefore, Unsafe.getMemUsedByTag(READER));
        });
    }

    @Test
    public void testCapacityFitSkipsBothCaches() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long capacity = expectedCapacity(LEN);
            if (capacity > LEN) {
                final CountingFacade ff = new CountingFacade();
                try (MemoryCMRImpl current = growingView(ff, path.$(), LEN, READER)) {
                    final long start = current.addressOf(0);
                    put(file, LEN, 81);
                    put(file, capacity - 1, 82);
                    current.extend(LEN + 1);
                    Assert.assertEquals(0, ff.remaps);
                    Assert.assertEquals(81, current.getByte(LEN));
                    final FutureTask<Byte> growth = new FutureTask<>(() -> {
                        current.changeSize(capacity);
                        return current.getByte(capacity - 1);
                    });
                    assertCompletesWhileCacheLocked(growth, 82);
                    Assert.assertEquals(0, ff.remaps);
                    assertView(current, start, capacity);
                    put(file, capacity, 83);
                    current.extend(capacity + 1);
                    Assert.assertEquals(1, ff.remaps);
                    Assert.assertEquals(83, current.getByte(capacity));
                    put(file, capacity + PAGE, 84);
                    current.extend(capacity + PAGE + 1);
                    Assert.assertEquals(1, ff.remaps);
                    Assert.assertEquals(84, current.getByte(capacity + PAGE));
                }
            } else {
                // A short view can still share a longer view when the OS disallows reservations.
                final CountingFacade ff = new CountingFacade();
                try (
                        MemoryCMRImpl pinned = growingView(ff, path.$(), LEN, CREATOR);
                        MemoryCMRImpl prefix = growingView(ff, path.$(), PAGE, READER)
                ) {
                    Assert.assertEquals(LEN, file.length());
                    Assert.assertEquals(pinned.addressOf(0), prefix.addressOf(0));
                    assertCompletesWhileCacheLocked(new FutureTask<>(() -> {
                        prefix.extend(LEN);
                        return prefix.getByte(LEN - 1);
                    }), 13);
                    Assert.assertEquals(0, ff.remaps);
                    assertView(prefix, pinned.addressOf(0), LEN);
                    put(file, LEN, 83);
                    prefix.extend(LEN + 1);
                    Assert.assertEquals(1, ff.remaps);
                    Assert.assertEquals(83, prefix.getByte(LEN));
                    Assert.assertNotEquals(pinned.addressOf(0), prefix.addressOf(0));
                    Assert.assertEquals(13, pinned.getByte(LEN - 1));
                }
            }
        });
    }

    @Test
    public void testDisabledGrowthKeepsFileSharing() throws Exception {
        withFile(false, (file, path, fd) -> {
            Files.isMmapGrowthEnabled = false;
            final long before = mapped();
            try (View old = new View(fd, LEN, CREATOR); View next = new View(fd, LEN, READER)) {
                Assert.assertEquals(before + LEN, mapped());
                Assert.assertEquals(old.address, next.address);
                put(file, LEN, 47);
                next.resize(LEN + 1);
                Assert.assertNotEquals(old.address, next.address);
                old.check(LEN - 1, 13);
                next.check(LEN, 47);
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testGenericReadOnlyUsesExactLength() throws Exception {
        withFile(false, (file, path, fd) -> {
            final LinuxCalls calls = new LinuxCalls() {
                @Override
                protected boolean canReserve(int fd, long proposed) {
                    throw new AssertionError("ordinary views should not probe the filesystem");
                }
            };
            final MmapCache cache = newCache(calls);
            final int osFd = Files.toOsFd(fd);
            final long before = mapped();
            long len = LEN;
            long address = cache.cacheMmap(osFd, 1, len, 0, Files.MAP_RO, CREATOR);
            Assert.assertTrue(address > 0);
            try {
                Assert.assertEquals(before + len, mapped());
                final long grown = cache.mremap(osFd, 1, address, len, len + 1, 0, Files.MAP_RO, CREATOR);
                Assert.assertTrue(grown > 0);
                address = grown;
                len++;
                Assert.assertEquals(len, cache.getMappingCapacity(address));
                Assert.assertEquals(before + len, mapped());
            } finally {
                cache.unmap(address, len, CREATOR);
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testGrowthBudgetFallsBackToExactRequest() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long size = 1L << 56;
            final class Probe extends MmapCache.LinuxMmap {
                int attempts;

                @Override
                protected long map(int fd, long length) {
                    // The real eligibility check must skip a reservation larger
                    // than the process address window. Do not actually map it.
                    Assert.assertEquals(size, length);
                    attempts++;
                    return FilesFacade.MAP_FAILED;
                }
            }
            final Probe calls = new Probe();
            final MmapCache cache = newCache(calls);
            Assert.assertEquals(FilesFacade.MAP_FAILED, cache.cacheMmap(Files.toOsFd(fd), 1, size, 0, Files.MAP_RO_GROW, READER));
            Assert.assertEquals(1, calls.attempts);
        });
    }

    @Test
    public void testGrowthCapacityAndFallbackLengths() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long limit = Long.MAX_VALUE / 2 / PAGE * PAGE;
            final long before = mapped();
            for (long size : new long[]{
                    1, PAGE - 1, PAGE, PAGE + 1, 128 * 1024, MIN_EXTRA - 1, MIN_EXTRA, MIN_EXTRA + 1,
                    (8L << 20) - 1, 8L << 20, (8L << 20) + 1, 256L << 20, 1L << 30,
                    5_120_000_000L, MAX_EXTRA - PAGE, MAX_EXTRA - 1, MAX_EXTRA, MAX_EXTRA + 1, MAX_EXTRA + PAGE,
                    1L << 40, limit - 1, limit, limit + 1, Long.MAX_VALUE / 2, Long.MAX_VALUE
            }) {
                final long capacity = size > PAGE && size <= limit ? growthCapacity(size) : size;
                final class Probe extends ReservingLinuxCalls {
                    int attempts;

                    @Override
                    protected long map(int fd, long length) {
                        Assert.assertEquals(attempts == 0 ? capacity : size, length);
                        attempts++;
                        return FilesFacade.MAP_FAILED;
                    }
                }
                final Probe calls = new Probe();
                final MmapCache cache = newCache(calls);
                Assert.assertEquals(FilesFacade.MAP_FAILED, cache.cacheMmap(Files.toOsFd(fd), 1, size, 0, Files.MAP_RO_GROW, READER));
                Assert.assertEquals(capacity == size ? 1 : 2, calls.attempts);
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testGrowthDoesNotSurviveReaderRebind() throws Exception {
        withFile(false, (file, path, fd) -> {
            final FilesFacade ff = FilesFacadeImpl.INSTANCE;
            final long before = mapped();
            try (MemoryCMRImpl view = growingView(ff, path.$(), LEN, CREATOR)) {
                Assert.assertEquals(before + expectedCapacity(LEN), mapped());
                view.of(ff, path.$(), 0, LEN, CREATOR, 0);
                Assert.assertEquals(before + LEN, mapped());
                put(file, LEN, 17);
                view.extend(LEN + 1);
                Assert.assertEquals(before + LEN + 1, mapped());
                Assert.assertEquals(17, view.getByte(LEN));
                view.ofColumn(ff, path.$(), 0, CREATOR, -1, true);
                Assert.assertEquals(before, mapped());
                view.extend(LEN);
                Assert.assertEquals(before + expectedCapacity(LEN), mapped());
                view.ofColumn(ff, path.$(), LEN, CREATOR, Files.POSIX_MADV_SEQUENTIAL, true);
                Assert.assertEquals(before + LEN, mapped());
                view.extend(LEN + 1);
                Assert.assertEquals(before + LEN + 1, mapped());
                Assert.assertEquals(17, view.getByte(LEN));
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testHistoricalColumnPromotesOnGrowthOnly() throws Exception {
        withFile(false, (file, path, fd) -> {
            final CountingFacade ff = new CountingFacade();
            final long before = mapped();
            try (MemoryCMRDetachedImpl view = new MemoryCMRDetachedImpl(ff, path.$(), LEN, CREATOR, true)) {
                Assert.assertEquals(before + LEN, mapped());
                Assert.assertTrue(view.tryChangeSize(LEN));
                Assert.assertEquals(0, ff.remaps);
                put(file, LEN, 17);
                Assert.assertTrue(view.tryChangeSize(LEN + 1));
                Assert.assertEquals(1, ff.remaps);
                Assert.assertEquals(17, view.getByte(LEN));
                Assert.assertEquals(before + expectedCapacity(LEN + 1), mapped());
                Assert.assertTrue(view.tryChangeSize(LEN));
                Assert.assertEquals(before + LEN, mapped());
                Assert.assertEquals(2, ff.remaps);
                view.of(ff, path.$(), LEN, LEN, CREATOR, 0, -1, false);
                Assert.assertEquals(before + LEN, mapped());
                Assert.assertFalse(view.tryChangeSize(LEN + 1));
                Assert.assertEquals(LEN, view.size());
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testHistoricalGrowthRequiresSameFileKey() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long before = mapped();
            final MmapCache cache = newCache(new LinuxCalls());
            final int osFd = Files.toOsFd(fd);
            put(file, LEN + PAGE, 49);
            long length = LEN;
            long addr = cache.cacheMmap(osFd, 1, length, 0, Files.MAP_RO_COLUMN, CREATOR);
            Assert.assertTrue(addr > 0);
            try {
                // A reopened descriptor can name the same inode but start a new cache lifetime.
                long next = cache.mremap(osFd, 2, addr, length, LEN + 1, 0, Files.MAP_RO_COLUMN, CREATOR);
                Assert.assertTrue(next > 0);
                length = LEN + 1;
                addr = next;
                Assert.assertEquals(before + length, mapped());
                Assert.assertEquals(length, cache.getMappingCapacity(addr));
                // The original owner can still report growth under its own key.
                next = cache.mremap(osFd, 1, addr, length, LEN + PAGE + 1, 0, Files.MAP_RO_COLUMN, CREATOR);
                Assert.assertTrue(next > 0);
                length = LEN + PAGE + 1;
                addr = next;
                Assert.assertEquals(49, Unsafe.getByte(addr + length - 1));
                Assert.assertEquals(before + expectedCapacity(length), mapped());
            } finally {
                cache.unmap(addr, length, CREATOR);
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testHistoricalOnlyPromotesCachedColumns() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long before = mapped();
            final FilesFacade ff = FilesFacadeImpl.INSTANCE;
            final long body = LEN + 1;
            put(file, body, 49);
            try (MemoryCMRImpl uncached = new MemoryCMRImpl(true)) {
                uncached.ofColumn(ff, path.$(), LEN, CREATOR, -1, false);
                Assert.assertEquals(before + LEN, mapped());
                uncached.extend(body + 1);
                Assert.assertEquals(before + body + 1, mapped());
                Assert.assertEquals(49, uncached.getByte(body));
            }
            try (MemoryCMRImpl old = new MemoryCMRImpl(); MemoryCMRImpl next = new MemoryCMRImpl()) {
                old.ofColumn(ff, path.$(), PAGE, CREATOR, -1, false);
                next.ofColumn(ff, path.$(), LEN, CREATOR, -1, false);
                // Finding a header followed by the body does not imply growth.
                Assert.assertEquals(before + PAGE + LEN, mapped());
                old.close();
                old.of(ff, path.$(), 0, body, CREATOR, 0);
                Assert.assertEquals(before + LEN + body, mapped());
                // One more byte still fits the last page. Share it without reserving.
                next.ofColumn(ff, path.$(), body + 1, CREATOR, -1, false);
                Assert.assertEquals(old.addressOf(0), next.addressOf(0));
                Assert.assertEquals(before + body + 1, mapped());
                Assert.assertEquals(49, next.getByte(body));
                Assert.assertFalse(old.isMapped(body, 1));
                // Both views have the same tag. Only a column can start a reservation.
                put(file, LEN + PAGE, 53);
                next.ofColumn(ff, path.$(), body + PAGE, CREATOR, -1, false);
                Assert.assertEquals(before + body + 1 + expectedCapacity(body + PAGE), mapped());
                Assert.assertEquals(53, next.getByte(LEN + PAGE));
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testHistoricalSingleOwnerWaitsForNextPage() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long before = mapped();
            put(file, LEN, 13);
            try (MemoryCMRImpl view = new MemoryCMRImpl()) {
                view.ofColumn(FilesFacadeImpl.INSTANCE, path.$(), LEN + 1, CREATOR, -1, false);
                final long original = view.addressOf(0);
                put(file, LEN + 1, 21);
                view.extend(LEN + 2);
                assertView(view, original, LEN + 2);
                Assert.assertEquals(21, view.getByte(LEN + 1));
                Assert.assertEquals(before + LEN + 2, mapped());
                put(file, LEN + PAGE, 25);
                view.extend(LEN + PAGE + 1);
                Assert.assertEquals(25, view.getByte(LEN + PAGE));
                Assert.assertEquals(before + expectedCapacity(LEN + PAGE + 1), mapped());
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testLazyCloseClearsLogicalRange() throws Exception {
        withFile(false, (file, path, fd) -> {
            try (MemoryCMORImpl view = new MemoryCMORImpl()) {
                view.ofOffset(FilesFacadeImpl.INSTANCE, path.$(), PAGE, LEN, CREATOR, 0);
                Assert.assertEquals(LEN - PAGE, view.size());
                view.close();
                Assert.assertEquals(0, view.size());
                Assert.assertFalse(view.isMapped(0, 1));
                view.ofOffset(FilesFacadeImpl.INSTANCE, path.$(), PAGE, PAGE + 1, CREATOR, 0);
                Assert.assertEquals(1, view.size());
                Assert.assertEquals(12, view.getByte(PAGE));
            }
        });
    }

    @Test
    public void testLogicalRangeRejectsOverflow() throws Exception {
        withFile(false, (file, path, fd) -> {
            try (MemoryCMRImpl view = new MemoryCMRImpl(FilesFacadeImpl.INSTANCE, path.$(), PAGE, CREATOR)) {
                Assert.assertFalse(view.isMapped(-1, 1));
                Assert.assertFalse(view.isMapped(0, -1));
                Assert.assertFalse(view.isMapped(2, Long.MAX_VALUE));
                Assert.assertFalse(view.isMapped(Long.MAX_VALUE, PAGE));
                Assert.assertEquals(0, view.map(Long.MIN_VALUE, Long.MIN_VALUE));
                assertView(view, view.addressOf(0), PAGE);
            }
        });
    }

    @Test
    public void testMappingResultFollowsDescriptor() throws Exception {
        withFile(false, (file, path, fd) -> {
            final FilesFacade ff = FilesFacadeImpl.INSTANCE;
            final MmapCache.Mapping mapping = new MmapCache.Mapping();
            final long original = ff.openRO(path.$(), mapping);
            Assert.assertTrue(original >= 0);
            try (MemoryCMRImpl pinned = growingView(ff, path.$(), LEN, CREATOR)) {
                Assert.assertTrue(Files.remove(path.$()));
                try (RandomAccessFile replacement = new RandomAccessFile(path.toString(), "rw")) {
                    put(replacement, LEN - 1, 37);
                }
                // A plain open supplies no key. The temporary result still refers to the old file.
                final long fresh = ff.openRO(path.$());
                Assert.assertTrue(fresh >= 0);
                try {
                    final long address = ff.mapReadOnly(fresh, 0, 0, LEN, Files.MAP_RO, READER, mapping);
                    Assert.assertTrue(address > 0);
                    try {
                        Assert.assertEquals(37, Unsafe.getByte(address + LEN - 1));
                        Assert.assertEquals(LEN, mapping.capacity());
                        Assert.assertEquals(13, pinned.getByte(LEN - 1));
                    } finally {
                        ff.munmap(address, LEN, READER);
                    }
                } finally {
                    ff.close(fresh);
                }
                Files.FS_CACHE_ENABLED = false;
                try {
                    final long uncached = ff.openRO(path.$(), mapping);
                    Assert.assertTrue(uncached >= 0);
                    try {
                        Assert.assertEquals(0, mapping.fileKey(original));
                        Assert.assertEquals(0, mapping.fileKey(fresh));
                        Assert.assertEquals(0, mapping.fileKey(uncached));
                        Assert.assertEquals(0, mapping.capacity());
                    } finally {
                        ff.close(uncached);
                    }
                } finally {
                    Files.FS_CACHE_ENABLED = true;
                }
            } finally {
                ff.close(original);
            }
        });
    }

    @Test
    public void testNativeTagsKeepExactLengths() throws Exception {
        withFile(false, (file, path, fd) -> {
            final int tag = MemoryTag.NATIVE_TABLE_READER;
            final long before = Unsafe.getMemUsedByTag(tag);
            try (View view = new View(fd, LEN, tag)) {
                Assert.assertEquals(before + LEN, Unsafe.getMemUsedByTag(tag));
                Assert.assertEquals(LEN, mappedExtent(view.address));
                put(file, LEN, 45);
                view.resize(LEN + 1);
                Assert.assertEquals(before + LEN + 1, Unsafe.getMemUsedByTag(tag));
                view.check(LEN, 45);
            }
            Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
        });
    }

    @Test
    public void testOpenReaderKeepsItsFileKeyAcrossReplacement() throws Exception {
        withFile(false, (file, path, fd) -> {
            try (
                    MemoryCMRImpl old = growingView(FilesFacadeImpl.INSTANCE, path.$(), LEN, CREATOR);
                    MemoryCMRImpl current = growingView(FilesFacadeImpl.INSTANCE, path.$(), LEN, READER)
            ) {
                Assert.assertEquals(old.addressOf(0), current.addressOf(0));
                put(file, GROWN - 1, 23);
                Assert.assertTrue(Files.remove(path.$()));
                try (RandomAccessFile replacement = new RandomAccessFile(path.toString(), "rw")) {
                    put(replacement, GROWN - 1, 37);
                }
                current.ofColumn(FilesFacadeImpl.INSTANCE, path.$(), GROWN, READER, -1, true);
                Assert.assertEquals(37, current.getByte(GROWN - 1));

                assertCompletesWhileFdCacheLocked(new FutureTask<>(() -> {
                    old.extend(GROWN);
                    return old.getByte(GROWN - 1);
                }), 23);
                Assert.assertEquals(11, old.getByte(0));
                Assert.assertNotEquals(old.addressOf(0), current.addressOf(0));
                Assert.assertEquals(37, current.getByte(GROWN - 1));
            }
        });
    }

    @Test
    public void testPortableCacheDoesNotOfferGrowthCapacity() throws Exception {
        withFile(false, (file, path, fd) -> {
            final MmapCache cache = newPortableCache();
            final long before = mapped();
            final long base = cache.cacheMmap(Files.toOsFd(fd), 1, LEN, 0, Files.MAP_RO_GROW, CREATOR);
            Assert.assertTrue(base > 0);
            try {
                Assert.assertEquals(before + LEN, mapped());
                Assert.assertEquals(0, cache.getMappingCapacity(base));
            } finally {
                cache.unmap(base, LEN, CREATOR);
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testPortableCacheReleasesLastOwnerSynchronously() throws Exception {
        withFile(false, (file, path, fd) -> {
            final MmapCache cache = newPortableCache();
            final int osFd = Files.toOsFd(fd);
            final long before = mapped();
            final long full = cache.cacheMmap(osFd, 1, LEN, 0, Files.MAP_RO_GROW, CREATOR);
            Assert.assertTrue(full > 0);
            final long prefix = cache.cacheMmap(osFd, 1, PAGE, 0, Files.MAP_RO_GROW, READER);
            try {
                Assert.assertEquals(full, prefix);
                cache.unmap(full, LEN, CREATOR);
                Assert.assertEquals(before + LEN, mapped());
                Assert.assertEquals(11, Unsafe.getByte(prefix));
            } finally {
                cache.unmap(prefix, PAGE, READER);
            }
            Assert.assertEquals(before, mapped());
            Assert.assertFalse(cache.asyncMunmap());
        });
    }

    @Test
    public void testPortableCacheUsesIndependentViewsForGrowth() throws Exception {
        withFile(true, (file, path, fd) -> {
            final MmapCache cache = newPortableCache();
            final int osFd = Files.toOsFd(fd);
            final long before = mapped();
            final long old = cache.cacheMmap(osFd, 1, LEN, 0, Files.MAP_RO_GROW, CREATOR);
            put(file, LEN, 65);
            final long longer = cache.cacheMmap(osFd, 1, LEN + 1, 0, Files.MAP_RO_GROW, READER);
            try {
                Assert.assertNotEquals(old, longer);
                Assert.assertEquals(before + LEN, mapped());
                Assert.assertEquals(13, Unsafe.getByte(old + LEN - 1));
                Assert.assertEquals(65, Unsafe.getByte(longer + LEN));
                // Simulate a platform whose native remap already attempted a
                // replacement. Its failure must preserve the old mapping.
                split(longer);
                Assert.assertEquals(-1, cache.mremap(osFd, 1, longer, LEN + 1, GROWN, 0, Files.MAP_RO_GROW, READER));
                Assert.assertEquals(65, Unsafe.getByte(longer + LEN));
            } finally {
                cache.unmap(old, LEN, CREATOR);
                cache.unmap(longer, LEN + 1, READER);
                cache.asyncMunmap();
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testPrefixReopenAndCapacityCrossing() throws Exception {
        withFile(true, (file, path, fd) -> {
            final long before = mapped();
            final long readerBefore = Unsafe.getMemUsedByTag(READER);
            final long start;
            final long capacity = expectedCapacity(LEN);
            try (View original = new View(fd, LEN, CREATOR)) {
                start = original.address;
            }
            Assert.assertEquals(before + capacity, mapped());
            try (
                    MemoryCMRImpl prefix = new MemoryCMRImpl(FilesFacadeImpl.INSTANCE, path.$(), PAGE, READER);
                    MemoryCMRImpl current = growingView(FilesFacadeImpl.INSTANCE, path.$(), LEN, READER)
            ) {
                Assert.assertTrue(Files.getMmapCache().asyncMunmap());
                Assert.assertEquals(start, prefix.addressOf(0));
                put(file, capacity - 1, 37);
                current.extend(capacity);
                Assert.assertEquals(start, current.addressOf(0));
                Assert.assertEquals(37, current.getByte(capacity - 1));
                put(file, capacity, 41);
                current.extend(capacity + 1);
                Assert.assertNotEquals(start, current.addressOf(0));
                Assert.assertEquals(41, current.getByte(capacity));
                assertView(prefix, start, PAGE);
                prefix.extend(capacity);
                Assert.assertEquals(37, prefix.getByte(capacity - 1));
                Assert.assertEquals(before + capacity, mapped());
                prefix.extend(capacity + 1);
                Assert.assertEquals(current.addressOf(0), prefix.addressOf(0));
                Assert.assertEquals(41, prefix.getByte(capacity));
                Assert.assertTrue(Files.getMmapCache().asyncMunmap());
                Assert.assertEquals(before, mapped());
                Assert.assertEquals(0, mappedExtent(start));
            }
            Assert.assertTrue(Files.getMmapCache().asyncMunmap());
            Assert.assertEquals(readerBefore, Unsafe.getMemUsedByTag(READER));
        });
    }

    @Test
    public void testReopenOffsetViewWithAnotherTag() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long before = mapped();
            final long readerBefore = Unsafe.getMemUsedByTag(READER);
            final FilesFacade ff = FilesFacadeImpl.INSTANCE;
            try (MemoryCMORImpl view = new MemoryCMORImpl()) {
                view.ofOffset(ff, path.$(), PAGE, LEN, CREATOR, 0);
                Assert.assertEquals(12, view.getByte(PAGE));
                Assert.assertEquals(before + LEN - PAGE, mapped());
                view.ofOffset(ff, path.$(), PAGE, PAGE + 1, READER, 0);
                Assert.assertEquals(12, view.getByte(PAGE));
                Assert.assertEquals(before, mapped());
                Assert.assertEquals(readerBefore + 1, Unsafe.getMemUsedByTag(READER));
            }
            Assert.assertEquals(readerBefore, Unsafe.getMemUsedByTag(READER));
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testReopenUncachedViewWithAnotherTag() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long before = mapped();
            final long readerBefore = Unsafe.getMemUsedByTag(READER);
            file.seek(0);
            file.writeLong(Long.reverseBytes(PAGE));
            final FilesFacade ff = FilesFacadeImpl.INSTANCE;
            try (MemoryCMRImpl view = new MemoryCMRImpl(true)) {
                view.of(ff, path.$(), 0, LEN, CREATOR, 0);
                Assert.assertEquals(before + LEN, mapped());
                view.ofWithSizeFromHeader(ff, path.$(), READER);
                Assert.assertEquals(before, mapped());
                Assert.assertEquals(readerBefore + PAGE, Unsafe.getMemUsedByTag(READER));
                assertView(view, view.addressOf(0), PAGE);
                view.of(ff, path.$(), 0, LEN, CREATOR, 0);
                Assert.assertEquals(readerBefore, Unsafe.getMemUsedByTag(READER));
                Assert.assertEquals(before + LEN, mapped());
                Assert.assertEquals(13, view.getByte(LEN - 1));
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testResizeDoesNotPublishUnderReopenedFileKey() throws Exception {
        withFile(false, (file, path, fd) -> {
            final LinuxCalls calls = new LinuxCalls();
            final MmapCache cache = newCache(calls);
            final int osFd = Files.toOsFd(fd);
            put(file, GROWN - 1, 49);
            final long old = cache.cacheMmap(osFd, 1, LEN, 0, Files.MAP_RO_GROW, CREATOR);
            Assert.assertTrue(old > 0);
            // A reopened descriptor can name the same file but have a new cache key.
            // Linux remaps the original view regardless of which fd the caller passed.
            final long resized = cache.mremap(osFd, 2, old, LEN, GROWN, 0, Files.MAP_RO_GROW, CREATOR);
            Assert.assertTrue(resized > 0);
            final long next = cache.cacheMmap(osFd, 2, GROWN, 0, Files.MAP_RO_GROW, READER);
            Assert.assertTrue(next > 0);
            try {
                Assert.assertNotEquals(resized, next);
                Assert.assertEquals(49, Unsafe.getByte(next + GROWN - 1));
                Assert.assertEquals(49, Unsafe.getByte(resized + GROWN - 1));
            } finally {
                cache.unmap(resized, GROWN, CREATOR);
                cache.unmap(next, GROWN, READER);
            }
        });
    }

    @Test
    public void testSamePage() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long before = mapped();
            try (View one = new View(fd, PAGE + 1, CREATOR, Files.MAP_RO); View two = new View(fd, PAGE + 2, READER, Files.MAP_RO)) {
                Assert.assertEquals(one.address, two.address);
                Assert.assertEquals(before + PAGE + 2, mapped());
                two.resize(2 * PAGE);
                Assert.assertEquals(one.address, two.address);
                Assert.assertEquals(before + 2 * PAGE, mapped());
                two.resize(2 * PAGE + 1);
                Assert.assertNotEquals(one.address, two.address);
                Assert.assertEquals(before + 2 * PAGE, mapped());
                one.check(PAGE, 12);
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testSharedShrinkKeepsOtherReaderCoverage() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long before = mapped();
            try (View old = new View(fd, LEN, CREATOR); View shortView = new View(fd, LEN, READER)) {
                shortView.resize(PAGE);
                shortView.check(0, 11);
                Assert.assertEquals(old.address, shortView.address);
                Assert.assertEquals(before + expectedCapacity(LEN), mapped());
                try (View next = new View(fd, LEN, READER)) {
                    Assert.assertEquals(old.address, next.address);
                    next.check(LEN - 1, 13);
                }
                old.check(LEN - 1, 13);
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testSingleOwnerChangesTagOnGrowth() throws Exception {
        withFile(true, (file, path, fd) -> {
            final long before = mapped();
            final long readerBefore = Unsafe.getMemUsedByTag(READER);
            for (int i = 0; i < 2; i++) {
                final long n = i == 0 ? PAGE + 1 : LEN;
                final int flags = i == 0 ? Files.MAP_RO : Files.MAP_RO_GROW;
                final long initial;
                try (View creator = new View(fd, n, CREATOR, flags)) {
                    initial = creator.address;
                }
                try (View sole = new View(fd, n, READER, flags)) {
                    Assert.assertEquals(initial, sole.address);
                    Assert.assertEquals(before + (i == 0 ? n : expectedCapacity(n)), mapped());
                    put(file, n, 67);
                    final long next = n == LEN ? expectedCapacity(n) + 1 : n + 1;
                    put(file, next - 1, 67);
                    sole.resize(next);
                    if (n != LEN) {
                        Assert.assertEquals(initial, sole.address);
                    }
                    Assert.assertEquals(before, mapped());
                    Assert.assertEquals(readerBefore + (i == 0 ? next : expectedCapacity(next)), Unsafe.getMemUsedByTag(READER));
                    sole.check(n, 67);
                }
                Assert.assertTrue(Files.getMmapCache().asyncMunmap());
                Assert.assertEquals(before, mapped());
                Assert.assertEquals(readerBefore, Unsafe.getMemUsedByTag(READER));
            }
        });
    }

    @Test
    public void testSingleOwnerGrowsByPartialPageBeforeShrink() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long before = mapped();
            put(file, GROWN - 2, 45);
            try (View view = new View(fd, LEN, CREATOR)) {
                view.resize(GROWN - 1);
                Assert.assertEquals(before + expectedCapacity(GROWN - 1), mapped());
                view.check(GROWN - 2, 45);
                view.resize(PAGE + 1);
                Assert.assertEquals(before + PAGE + 1, mapped());
                view.check(PAGE, 12);
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testSingleOwnerGrowsPastCapacity() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long before = mapped();
            try (View view = new View(fd, LEN, CREATOR)) {
                Assert.assertEquals(before + expectedCapacity(LEN), mapped());
                put(file, 3 * LEN, 73);
                view.resize(3 * LEN + 1);
                Assert.assertEquals(before + expectedCapacity(3 * LEN + 1), mapped());
                view.check(0, 11);
                view.check(3 * LEN, 73);
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testSingleOwnerShrinks() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long before = mapped();
            try (View view = new View(fd, LEN, CREATOR)) {
                Assert.assertEquals(before + expectedCapacity(LEN), mapped());
                view.resize(PAGE + 1);
                Assert.assertEquals(before + PAGE + 1, mapped());
                view.check(PAGE, 12);
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testSoleViewShrinksAndRegrows() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long before = mapped();
            final CountingFacade ff = new CountingFacade();
            try (MemoryCMRImpl view = growingView(ff, path.$(), LEN, CREATOR)) {
                view.changeSize(PAGE);
                Assert.assertEquals(1, ff.remaps);
                Assert.assertEquals(before + PAGE, mapped());
                assertView(view, view.addressOf(0), PAGE);
                Assert.assertEquals(PAGE, mappedExtent(view.addressOf(0)));
                view.extend(LEN);
                Assert.assertEquals(2, ff.remaps);
                Assert.assertEquals(before + expectedCapacity(LEN), mapped());
                assertView(view, view.addressOf(0), LEN);
                Assert.assertEquals(13, view.getByte(LEN - 1));
            }
            Assert.assertEquals(before, mapped());
        });
    }

    @Test
    public void testSplitMappingFallsBack() throws Exception {
        withFile(false, (file, path, fd) -> {
            final long before = mapped();
            for (long size : new long[]{LEN + PAGE + 1, GROWN}) {
                try (View old = new View(fd, LEN, CREATOR); View next = new View(fd, LEN, READER)) {
                    Assert.assertEquals(before + expectedCapacity(LEN), mapped());
                    split(old.address);
                    put(file, size - 1, 29);
                    next.resize(size);
                    Assert.assertEquals(size <= expectedCapacity(LEN), old.address == next.address);
                    Assert.assertEquals(before + expectedCapacity(LEN), mapped());
                    next.check(size - 1, 29);
                    old.check(LEN - 1, 13);
                }
                Assert.assertEquals(before, mapped());
            }
        });
    }

    @Test
    public void testSupersededShrinkDoesNotDisplaceLongerView() throws Exception {
        withFile(false, (file, path, fd) -> {
            Files.isMmapGrowthEnabled = false;
            put(file, GROWN - 1, 49);
            try (View old = new View(fd, LEN, CREATOR); View current = new View(fd, GROWN, READER)) {
                Assert.assertNotEquals(old.address, current.address);
                old.resize(PAGE + 1);
                old.check(PAGE, 12);
                try (View next = new View(fd, GROWN, READER)) {
                    Assert.assertEquals(current.address, next.address);
                    next.check(GROWN - 1, 49);
                }
            }
        });
    }

    @Test
    public void testTruncateAndRepopulateReservedPages() throws Exception {
        withFile(false, (file, path, fd) -> {
            final CountingFacade ff = new CountingFacade();
            try (MemoryCMRImpl snapshot = growingView(ff, path.$(), LEN, READER)) {
                final long address = snapshot.addressOf(0);
                final long end = expectedCapacity(LEN) - 1;
                put(file, LEN, 37);
                put(file, end, 41);
                snapshot.extend(end + 1);
                Assert.assertEquals(41, snapshot.getByte(end));
                snapshot.close();
                Assert.assertEquals(0, mappedExtent(address));
                file.setLength(LEN);
                snapshot.ofColumn(ff, path.$(), LEN, READER, -1, true);
                final long renewed = snapshot.addressOf(0);
                put(file, end, 91);
                snapshot.extend(end + 1);
                Assert.assertEquals(91, snapshot.getByte(end));
                Assert.assertEquals(renewed, snapshot.addressOf(0));
                Assert.assertEquals(0, ff.remaps);
                Assert.assertEquals(end + 1, file.length());
            }
        });
    }

    private static void assertCompletesWhileCacheLocked(FutureTask<Byte> read, int expected) throws Exception {
        assertCompletesWhileLocked(Files.getMmapCache(), read, expected);
    }

    private static void assertCompletesWhileFdCacheLocked(FutureTask<Byte> read, int expected) throws Exception {
        // Debug validation deliberately checks the descriptor under the lock.
        final boolean isParanoiaEnabled = ParanoiaState.FD_PARANOIA_MODE;
        try {
            ParanoiaState.FD_PARANOIA_MODE = false;
            assertCompletesWhileLocked(Files.getFdCacheLock(), read, expected);
        } finally {
            ParanoiaState.FD_PARANOIA_MODE = isParanoiaEnabled;
        }
    }

    private static void assertCompletesWhileLocked(Object lock, FutureTask<Byte> read, int expected) throws Exception {
        final Thread worker = Thread.ofPlatform().unstarted(read);
        try {
            synchronized (lock) {
                worker.start();
                Assert.assertEquals(expected, read.get(10, TimeUnit.SECONDS).byteValue());
            }
        } finally {
            worker.join();
        }
    }

    private static MmapCache newPortableCache() {
        return MmapCache.forTesting(new MmapCache.LinuxMmap() {
            @Override
            protected boolean isSupported() {
                return false;
            }

            @Override
            protected int unmap(long address, long length) {
                throw new AssertionError("Linux operations disabled");
            }
        }, 2);
    }
}
