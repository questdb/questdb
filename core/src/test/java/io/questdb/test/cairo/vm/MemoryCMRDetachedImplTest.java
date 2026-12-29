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

package io.questdb.test.cairo.vm;

import io.questdb.cairo.vm.MemoryCMRDetachedImpl;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

public class MemoryCMRDetachedImplTest extends AbstractCairoTest {
    private static final long FILE_SIZE = 2 * Long.BYTES;

    @Test
    public void testCloseClosesFdBeforeUnmapping() throws Exception {
        final LongList fdCountsAtUnmap = new LongList();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public void munmap(long address, long size, int memoryTag) {
                fdCountsAtUnmap.add(Files.getOpenFileCount());
                super.munmap(address, size, memoryTag);
            }
        };
        assertMemoryLeak(() -> {
            try (Path path = new Path()) {
                createSizedFile(ff, path);
                final long fdsBefore = Files.getOpenFileCount();
                try (MemoryCMRDetachedImpl mem = new MemoryCMRDetachedImpl(ff, path.$(), FILE_SIZE, MemoryTag.MMAP_DEFAULT, true)) {
                    Assert.assertEquals(fdsBefore + 1, Files.getOpenFileCount());
                    Assert.assertEquals(42, mem.getLong(Long.BYTES));
                }
                Assert.assertEquals(1, fdCountsAtUnmap.size());
                Assert.assertEquals(fdsBefore, fdCountsAtUnmap.getQuick(0));
                Assert.assertEquals(fdsBefore, Files.getOpenFileCount());
            }
        });
    }

    @Test
    public void testFailedFdCloseIsNotRetried() throws Exception {
        final AtomicInteger closeCount = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                if (fd != -1) {
                    closeCount.incrementAndGet();
                    super.close(fd);
                }
                return false;
            }
        };
        assertMemoryLeak(() -> {
            try (Path path = new Path(); MemoryCMRDetachedImpl mem = new MemoryCMRDetachedImpl()) {
                createSizedFile(configuration.getFilesFacade(), path);
                final long fdsBefore = Files.getOpenFileCount();
                int expectedCloseCount = 0;
                for (boolean isFdKeptOpen : new boolean[]{true, false}) {
                    mem.of(ff, path.$(), 0, FILE_SIZE, MemoryTag.MMAP_DEFAULT, 0, -1, isFdKeptOpen);
                    Assert.assertEquals(42, mem.getLong(Long.BYTES));
                    mem.close();
                    Assert.assertFalse(mem.isOpen());
                    mem.close();
                    Assert.assertEquals(++expectedCloseCount, closeCount.get());
                    Assert.assertEquals(fdsBefore, Files.getOpenFileCount());
                }
            }
        });
    }

    @Test
    public void testOfWithSizeFromHeaderKeepsFdOnlyOnRequest() throws Exception {
        assertMemoryLeak(() -> {
            final FilesFacade ff = configuration.getFilesFacade();
            try (Path path = new Path(); MemoryCMRDetachedImpl mem = new MemoryCMRDetachedImpl()) {
                createSizedFile(ff, path);
                final long fdsBefore = Files.getOpenFileCount();
                mem.ofWithSizeFromHeader(ff, path.$(), MemoryTag.MMAP_DEFAULT);
                Assert.assertEquals(fdsBefore, Files.getOpenFileCount());
                Assert.assertEquals(FILE_SIZE, mem.size());
                Assert.assertEquals(42, mem.getLong(Long.BYTES));

                mem.ofWithSizeFromHeader(ff, path.$(), MemoryTag.MMAP_DEFAULT, true);
                Assert.assertEquals(fdsBefore + 1, Files.getOpenFileCount());
                Assert.assertEquals(42, mem.getLong(Long.BYTES));

                mem.close();
                Assert.assertEquals(fdsBefore, Files.getOpenFileCount());
            }
        });
    }

    private static void createSizedFile(FilesFacade ff, Path path) {
        path.of(configuration.getDbRoot()).concat("sized");
        final long buf = Unsafe.malloc(FILE_SIZE, MemoryTag.NATIVE_DEFAULT);
        final long fd = ff.openRW(path.$(), configuration.getWriterFileOpenOpts());
        try {
            Unsafe.putLong(buf, FILE_SIZE);
            Unsafe.putLong(buf + Long.BYTES, 42);
            Assert.assertEquals(FILE_SIZE, ff.write(fd, buf, FILE_SIZE, 0));
        } finally {
            ff.close(fd);
            Unsafe.free(buf, FILE_SIZE, MemoryTag.NATIVE_DEFAULT);
        }
    }
}
