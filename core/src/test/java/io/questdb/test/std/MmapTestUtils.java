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

import io.questdb.std.Files;
import io.questdb.std.MmapCache;
import io.questdb.std.Os;
import io.questdb.std.str.Path;
import org.junit.Assert;

import java.io.IOException;

public final class MmapTestUtils extends MmapCache.LinuxMmap {
    private static final MmapTestUtils PROBE = new MmapTestUtils();

    private MmapTestUtils() {
    }

    // Ask only about the host and the file. The tests independently specify which
    // readers should request a reservation, its length and what they may read.
    public static boolean hasGrowthSupport(long fd) {
        return Os.isLinux() && Files.isMmapGrowthEnabled && PROBE.canReserve(Files.toOsFd(fd), Files.PAGE_SIZE * 2);
    }

    public static boolean hasGrowthSupport(CharSequence root) throws IOException {
        final var file = java.nio.file.Files.createTempFile(java.nio.file.Path.of(root.toString()), "mmap", ".d");
        try (Path path = new Path().of(file.toString())) {
            final long fd = Files.openRONoCache(path.$());
            Assert.assertTrue(fd >= 0);
            try {
                return hasGrowthSupport(fd);
            } finally {
                Files.close(fd);
            }
        } finally {
            java.nio.file.Files.delete(file);
        }
    }
}
