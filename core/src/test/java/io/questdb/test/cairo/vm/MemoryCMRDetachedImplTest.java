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
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class MemoryCMRDetachedImplTest extends AbstractCairoTest {

    @Test
    public void testOfWithSizeFromHeaderKeepsFdOnlyOnRequest() throws Exception {
        assertMemoryLeak(() -> {
            final FilesFacade ff = configuration.getFilesFacade();
            final long fileSize = 2 * Long.BYTES;
            try (Path path = new Path(); MemoryCMRDetachedImpl mem = new MemoryCMRDetachedImpl()) {
                path.of(configuration.getDbRoot()).concat("sized");
                final long buf = Unsafe.malloc(fileSize, MemoryTag.NATIVE_DEFAULT);
                final long fd = ff.openRW(path.$(), configuration.getWriterFileOpenOpts());
                try {
                    Unsafe.putLong(buf, fileSize);
                    Unsafe.putLong(buf + Long.BYTES, 42);
                    Assert.assertEquals(fileSize, ff.write(fd, buf, fileSize, 0));
                } finally {
                    ff.close(fd);
                    Unsafe.free(buf, fileSize, MemoryTag.NATIVE_DEFAULT);
                }

                final long fdsBefore = Files.getOpenFileCount();
                mem.ofWithSizeFromHeader(ff, path.$(), MemoryTag.MMAP_DEFAULT);
                Assert.assertEquals(fdsBefore, Files.getOpenFileCount());
                Assert.assertEquals(fileSize, mem.size());
                Assert.assertEquals(42, mem.getLong(Long.BYTES));

                mem.ofWithSizeFromHeader(ff, path.$(), MemoryTag.MMAP_DEFAULT, true);
                Assert.assertEquals(fdsBefore + 1, Files.getOpenFileCount());
                Assert.assertEquals(42, mem.getLong(Long.BYTES));

                mem.close();
                Assert.assertEquals(fdsBefore, Files.getOpenFileCount());
            }
        });
    }
}
