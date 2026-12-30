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
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.MmapCache;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;

public abstract class AbstractMmapCacheTest extends AbstractTest {
    protected static final long PAGE = Files.PAGE_SIZE;
    protected static final long SPAN = PAGE * PAGE / Long.BYTES;
    protected static final long LEN = 2 * SPAN;
    protected static final long MAX_EXTRA = 32L << 30;
    protected static final long MIN_EXTRA = 512L * 1024;
    protected static final long GROWN = LEN + Math.max(LEN, 8L * 1024 * 1024) + SPAN;
    protected static final int CREATOR = MemoryTag.MMAP_TABLE_WRITER;
    protected static final int READER = MemoryTag.MMAP_TABLE_READER;
    protected boolean hasGrowthSupport;

    protected static void assertView(MemoryCMRImpl view, long address, long length) {
        Assert.assertEquals(address, view.addressOf(0));
        Assert.assertEquals(length, view.size());
        Assert.assertEquals(length, view.getPageSize());
        Assert.assertEquals(address + length, view.addressHi());
        Assert.assertTrue(view.isMapped(0, length));
        Assert.assertTrue(view.isMapped(length, 0));
        Assert.assertFalse(view.isMapped(0, length + 1));
        Assert.assertFalse(view.isMapped(length, 1));
        Assert.assertEquals(address + length - 1, view.map(length - 1, 1));
    }

    protected static long growthCapacity(long length) {
        final long pages = (length - 1) / PAGE + 1;
        final long extra = length > MAX_EXTRA ? MAX_EXTRA : Math.max(pages * PAGE, MIN_EXTRA);
        return Math.addExact(pages * PAGE, extra);
    }

    protected static MemoryCMRImpl growingView(FilesFacade ff, LPSZ name, long size, int tag) {
        final MemoryCMRImpl view = new MemoryCMRImpl();
        view.ofColumn(ff, name, size, tag, -1, true);
        return view;
    }

    protected static long mapped() {
        return Unsafe.getMemUsedByTag(CREATOR);
    }

    protected static long mappedExtent(long address) throws IOException {
        final String prefix = Long.toHexString(address) + '-';
        for (String line : java.nio.file.Files.readAllLines(java.nio.file.Path.of("/proc/self/maps"))) {
            if (line.startsWith(prefix) && line.contains(" r--s ")) {
                return Long.parseLong(line, prefix.length(), line.indexOf(' '), 16) - address;
            }
        }
        return 0;
    }

    protected static MmapCache newCache(MmapCache.LinuxMmap calls) {
        return MmapCache.forTesting(calls, 2);
    }

    protected static void put(RandomAccessFile file, long at, int value) throws Exception {
        file.seek(at);
        file.write(value);
    }

    protected static void split(long address) {
        // Different advice on the first page splits the VMA. Linux cannot
        // grow the original range across this boundary.
        Assert.assertEquals(0, Files.madvise0(address, PAGE, Files.POSIX_MADV_RANDOM));
    }

    protected long expectedCapacity(long length) {
        return hasGrowthSupport && length > PAGE ? growthCapacity(length) : length;
    }

    protected void withFile(boolean isAsync, FileCheck check) throws Exception {
        Assume.assumeTrue(Os.isLinux());
        final boolean isCacheEnabled = Files.FS_CACHE_ENABLED;
        final boolean isAsyncEnabled = Files.ASYNC_MUNMAP_ENABLED;
        final boolean isGrowthEnabled = Files.isMmapGrowthEnabled;
        try {
            Files.FS_CACHE_ENABLED = true;
            Files.ASYNC_MUNMAP_ENABLED = isAsync;
            Files.isMmapGrowthEnabled = true;
            TestUtils.assertMemoryLeak(() -> {
                final File file = temp.newFile();
                try (Path path = new Path().of(file.getAbsolutePath()); RandomAccessFile writer = new RandomAccessFile(file, "rw")) {
                    put(writer, 0, 11);
                    put(writer, PAGE, 12);
                    put(writer, LEN - 1, 13);
                    final long fd = Files.openRO(path.$());
                    Assert.assertTrue(fd > -1);
                    try {
                        hasGrowthSupport = MmapTestUtils.hasGrowthSupport(fd);
                        check.run(writer, path, fd);
                    } finally {
                        Files.getMmapCache().asyncMunmap();
                        Files.close(fd);
                    }
                }
            });
        } finally {
            Files.FS_CACHE_ENABLED = isCacheEnabled;
            Files.ASYNC_MUNMAP_ENABLED = isAsyncEnabled;
            Files.isMmapGrowthEnabled = isGrowthEnabled;
        }
    }

    @FunctionalInterface
    protected interface FileCheck {
        void run(RandomAccessFile file, Path path, long fd) throws Exception;
    }

    protected static final class CountingFacade extends TestFilesFacadeImpl {
        int remaps;

        @Override
        public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
            remaps++;
            return super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
        }
    }

    protected static class LinuxCalls extends MmapCache.LinuxMmap {
        int adviceCount;
        long advisedAddress;
        long advisedLength;
        long lastLength;

        @Override
        protected int discardRange(long address, long length) {
            adviceCount++;
            advisedAddress = address;
            advisedLength = length;
            return super.discardRange(address, length);
        }

        @Override
        protected long map(int fd, long length) {
            lastLength = length;
            return super.map(fd, length);
        }
    }

    // Exercise reservation and fallback independently of the test filesystem.
    protected static class ReservingLinuxCalls extends LinuxCalls {
        @Override
        protected boolean canReserve(int fd, long capacity) {
            return true;
        }
    }

    protected static final class View implements QuietCloseable {
        private final long fd;
        private final int flags;
        private final int tag;
        long address;
        private long length;

        View(long fd, long length, int tag) {
            this(fd, length, tag, Files.MAP_RO_GROW);
        }

        View(long fd, long length, int tag, int flags) {
            this.fd = fd;
            this.flags = flags;
            this.tag = tag;
            this.length = length;
            address = Files.mmap(fd, length, 0, flags, tag);
            Assert.assertTrue(address > 0);
        }

        @Override
        public void close() {
            Files.munmap(address, length, tag);
        }

        void check(long at, int expected) {
            Assert.assertEquals(expected, Unsafe.getByte(address + at));
        }

        void resize(long newLength) {
            final long next = Files.mremap(fd, address, length, newLength, 0, flags, tag);
            Assert.assertTrue(next > 0);
            address = next;
            length = newLength;
        }
    }
}
