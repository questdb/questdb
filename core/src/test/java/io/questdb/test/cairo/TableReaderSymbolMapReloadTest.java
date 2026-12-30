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

package io.questdb.test.cairo;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

public class TableReaderSymbolMapReloadTest extends AbstractCairoTest {
    private boolean isCacheEnabled;

    @Before
    public void setUpFsCache() {
        isCacheEnabled = Files.FS_CACHE_ENABLED;
        Files.FS_CACHE_ENABLED = true;
    }

    @After
    public void tearDownFsCache() {
        Files.FS_CACHE_ENABLED = isCacheEnabled;
    }

    @Test
    public void testDictionaryActiveFailureAndPoolReturn() throws Exception {
        checkDictionaryFailure(false, true);
    }

    @Test
    public void testDictionaryActiveFailureAndRetry() throws Exception {
        checkDictionaryFailure(false, false);
    }

    @Test
    public void testDictionaryCopyFailureAndRetry() throws Exception {
        checkDictionaryFailure(true, false);
    }

    @Test
    public void testDictionaryFailedReopenBeforeSchemaChange() throws Exception {
        final DictionaryTracker tracker = new DictionaryTracker();
        assertMemoryLeak(tracker, () -> {
            execute("""
                    CREATE TABLE x (sym SYMBOL CAPACITY 4096 NOCACHE, alt SYMBOL CAPACITY 4096, ts TIMESTAMP)
                    TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("INSERT INTO x VALUES ('a', 'z', 1)");
            try (TableReader reader = getReader("x")) {
                Assert.assertEquals(1, reader.openPartition(0));
                execute("INSERT INTO x VALUES ('a', 'y', 2)");
                tracker.isFailRelease = true;
                try {
                    reader.reload();
                    Assert.fail("expected previous index release to fail");
                } catch (IllegalStateException e) {
                    Assert.assertEquals("dictionary release", e.getMessage());
                }
                // Fail the full reopen as well. The symbol reader now has a closed offset file.
                tracker.isFailGrowth = true;
                try {
                    reader.reload();
                    Assert.fail("expected key growth to fail");
                } catch (CairoException e) {
                    Assert.assertEquals(12, e.getErrno());
                    // Symbol 'a' hashes to bucket 97, with 32 bytes per key after the header.
                    Assert.assertEquals(
                            "could not remap file [previousSize=64, newSize=3200, offset=0, fd=" + tracker.failedFd + "]",
                            e.getFlyweightMessage().toString()
                    );
                } finally {
                    tracker.isFailGrowth = false;
                }
                execute("ALTER TABLE x ADD COLUMN more SYMBOL");
                execute("INSERT INTO x VALUES ('b', NULL, 3, 'q')");
                Assert.assertTrue(reader.reload());
                Assert.assertEquals(3, reader.openPartition(0));
                Assert.assertEquals(2, reader.getSymbolMapReader(0).getSymbolCount());
                Assert.assertEquals(2, reader.getSymbolMapReader(1).getSymbolCount());
                Assert.assertEquals(1, reader.getSymbolMapReader(3).getSymbolCount());
                Assert.assertEquals(1, reader.getSymbolMapReader(0).keyOf("b"));
                Assert.assertEquals(1, reader.getSymbolMapReader(1).keyOf("y"));
                Assert.assertTrue(reader.getSymbolMapReader(1).containsNullValue());
                Assert.assertEquals(0, reader.getSymbolMapReader(3).keyOf("q"));
                Assert.assertFalse(reader.reload());
            }
        });
    }

    @Test
    public void testDictionaryReload() throws Exception {
        checkDictionaryReload(false);
    }

    @Test
    public void testDictionaryReloadWal() throws Exception {
        checkDictionaryReload(true);
    }

    @Test
    public void testDictionaryReleaseFailure() throws Exception {
        final DictionaryTracker tracker = new DictionaryTracker();
        assertMemoryLeak(tracker, () -> {
            execute("CREATE TABLE x (sym SYMBOL NOCACHE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO x VALUES ('a', 1)");
            final TableReader first = getReader("x");
            try (first) {
                Assert.assertEquals(0, first.getSymbolMapReader(0).keyOf("a"));
            }
            execute("INSERT INTO x VALUES ('a', 2)");
            tracker.isFailRelease = true;
            try (TableReader ignored = getReader("x")) {
                Assert.fail("expected the old index to fail to close");
            } catch (IllegalStateException e) {
                Assert.assertEquals("dictionary release", e.getMessage());
                Assert.assertTrue(tracker.hasReplacement);
                Assert.assertFalse(first.isOpen());
            } finally {
                tracker.isFailRelease = false;
            }
            try (TableReader fresh = getReader("x")) {
                Assert.assertNotSame(first, fresh);
                Assert.assertEquals(2, fresh.openPartition(0));
                Assert.assertEquals(0, fresh.getSymbolMapReader(0).keyOf("a"));
            }
        });
    }

    @Test
    public void testDictionarySurvivesUnrelatedColumnChange() throws Exception {
        final DictionaryTracker tracker = new DictionaryTracker();
        assertMemoryLeak(tracker, () -> {
            execute("CREATE TABLE x (sym SYMBOL NOCACHE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO x VALUES ('a', 1)");
            try (TableReader reader = getReader("x")) {
                final StaticSymbolTable symbols = reader.newSymbolTable(0);
                Assert.assertEquals(0, symbols.keyOf("a"));
                execute("ALTER TABLE x ADD COLUMN price LONG");
                execute("INSERT INTO x VALUES ('a', 2, 100)");
                // Both the metadata transition and partition reconciliation refresh this dictionary.
                tracker.checkReload(reader);
                Assert.assertEquals(2, reader.openPartition(0));
                Assert.assertEquals(1, symbols.getSymbolCount());
                Assert.assertEquals(0, symbols.keyOf("a"));
                Assert.assertEquals("a", symbols.valueOf(0).toString());
                Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, symbols.keyOf("b"));
            }
        });
    }

    private static void assertDictionaries(TableReader reader, DictionaryTracker tracker) {
        Assert.assertEquals(2, reader.size());
        Assert.assertEquals(2, reader.getSymbolMapReader(1).getSymbolCount());
        Assert.assertEquals(4, tracker.opens);
        Assert.assertEquals(1, reader.getSymbolMapReader(0).getSymbolCount());
        Assert.assertEquals(0, reader.getSymbolMapReader(0).keyOf("a"));
        Assert.assertEquals(1, reader.getSymbolMapReader(1).keyOf("y"));
        Assert.assertEquals(0, reader.getSymbolMapReader(1).keyOf("z"));
        Assert.assertEquals(2, reader.openPartition(0));
        Assert.assertFalse(reader.reload());
    }

    private void checkDictionaryFailure(boolean isCopy, boolean isPooled) throws Exception {
        final DictionaryTracker tracker = new DictionaryTracker();
        assertMemoryLeak(tracker, () -> {
            execute("""
                    CREATE TABLE x (sym SYMBOL CAPACITY 4096 NOCACHE, alt SYMBOL CAPACITY 4096, ts TIMESTAMP)
                    TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("INSERT INTO x VALUES ('a', 'z', 1)");
            try (TableReader reader = getReader("x")) {
                Assert.assertEquals(1, reader.openPartition(0));
                Assert.assertEquals(1, reader.getSymbolMapReader(1).getSymbolCount());
                execute("INSERT INTO x VALUES ('a', 'y', 2)");
                try (TableReader source = isCopy ? getReader("x") : null) {
                    tracker.isFailRelease = true;
                    try {
                        if (isCopy) {
                            reader.goActiveAtTxn(source);
                        } else {
                            reader.reload();
                        }
                        Assert.fail("expected previous index release to fail");
                    } catch (IllegalStateException e) {
                        Assert.assertEquals("dictionary release", e.getMessage());
                        Assert.assertTrue(tracker.hasReplacement);
                    } finally {
                        tracker.isFailRelease = false;
                    }
                    tracker.isTracking = true;
                    if (!isPooled) {
                        Assert.assertTrue(reader.reload());
                        assertDictionaries(reader, tracker);
                    }
                }
            }
            if (isPooled) {
                try (TableReader reader = getReader("x")) {
                    assertDictionaries(reader, tracker);
                }
            }
        });
    }

    private void checkDictionaryReload(boolean isWal) throws Exception {
        final DictionaryTracker tracker = new DictionaryTracker();
        assertMemoryLeak(tracker, () -> {
            // Neither column has a partition index. The only bitmaps are the
            // two in the table directory. Five keys force hash collisions.
            execute("CREATE TABLE x (sym SYMBOL CAPACITY 8 NOCACHE, alt SYMBOL CAPACITY 8 CACHE, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR " + (isWal ? "WAL" : "BYPASS WAL"));
            execute("INSERT INTO x VALUES ('a', 'z', 1), ('b', 'y', 2), ('c', 'x', 3), ('d', 'w', 4), ('e', 'v', 5)");
            drainWalQueue();
            try (TableReader reader = getReader("x")) {
                final StaticSymbolTable first = reader.newSymbolTable(0);
                final StaticSymbolTable second = reader.newSymbolTable(1);
                Assert.assertEquals(4, first.keyOf("e"));
                Assert.assertEquals(0, second.keyOf("z"));
                Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, second.keyOf("a"));
                for (int i = 0; i < 2; i++) {
                    execute("INSERT INTO x VALUES ('a', 'v', " + (6 + i) + ")");
                    drainWalQueue();
                    tracker.checkReload(reader);
                    Assert.assertEquals(5, first.getSymbolCount());
                    Assert.assertEquals(5, second.getSymbolCount());
                    Assert.assertEquals(0, first.keyOf("a"));
                    Assert.assertEquals(4, second.keyOf("v"));
                }
                execute("INSERT INTO x VALUES ('z', 'a', 8), (NULL, NULL, 9)");
                drainWalQueue();
                Assert.assertTrue(reader.reload());
                Assert.assertEquals(6, first.getSymbolCount());
                Assert.assertEquals(6, second.getSymbolCount());
                Assert.assertTrue(first.containsNullValue());
                Assert.assertTrue(second.containsNullValue());
                Assert.assertEquals(5, first.keyOf("z"));
                Assert.assertEquals(5, second.keyOf("a"));
                Assert.assertEquals(SymbolTable.VALUE_IS_NULL, first.keyOf(null));
                Assert.assertEquals(SymbolTable.VALUE_IS_NULL, second.keyOf(null));
                Assert.assertEquals("z", first.valueOf(5).toString());
                Assert.assertEquals("a", second.valueOf(5).toString());
            }
        });
    }

    private static final class DictionaryTracker extends TestFilesFacadeImpl {
        private long failedFd;
        private boolean hasReplacement;
        private boolean isFailGrowth;
        private boolean isFailRelease;
        private boolean isTracking;
        private int lastDrops;
        private int opens;
        private int releases;

        @Override
        public int errno() {
            return isFailGrowth && failedFd > 0 ? 12 : super.errno();
        }

        @Override
        public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
            if (isFailGrowth && memoryTag == MemoryTag.MMAP_INDEX_READER) {
                failedFd = fd;
                return FilesFacade.MAP_FAILED;
            }
            return super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
        }

        @Override
        public void munmap(long address, long size, int memoryTag) {
            if (isFailRelease && memoryTag == MemoryTag.MMAP_INDEX_READER) {
                isFailRelease = false;
                hasReplacement = !Files.getMmapCache().isSingleUse(address);
                throw new IllegalStateException("dictionary release");
            }
            if (isTracking && memoryTag == MemoryTag.MMAP_INDEX_READER) {
                releases++;
                if (Files.getMmapCache().isSingleUse(address)) {
                    lastDrops++;
                }
            }
            super.munmap(address, size, memoryTag);
        }

        @Override
        public long openRO(LPSZ path) {
            if (isTracking && (Utf8s.endsWithAscii(path, ".k") || Utf8s.endsWithAscii(path, ".v"))) {
                opens++;
            }
            return super.openRO(path);
        }

        private void checkReload(TableReader reader) {
            opens = releases = lastDrops = 0;
            isTracking = true;
            try {
                Assert.assertTrue(reader.reload());
            } finally {
                isTracking = false;
            }
            Assert.assertEquals(4, opens);
            Assert.assertEquals(4, releases);
            Assert.assertEquals(0, lastDrops);
        }
    }
}
