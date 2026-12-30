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

import com.sun.management.ThreadMXBean;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SymbolMapCachePool;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.SymbolMapSegments;
import io.questdb.cairo.SymbolMapUtil;
import io.questdb.cairo.SymbolMapWriter;
import io.questdb.cairo.SymbolValueCountCollector;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.idx.BitmapIndexUtils;
import io.questdb.cairo.idx.BitmapIndexWriter;
import io.questdb.cairo.lv.LiveViewSymbolCache;
import io.questdb.cairo.lv.LiveViewSymbolTable;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMARW;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.griffin.engine.functions.bool.StaticSymbolKeys;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.Chars;
import io.questdb.std.DirectIntList;
import io.questdb.std.FilesFacade;
import io.questdb.std.Hash;
import io.questdb.std.IntList;
import io.questdb.std.IntObjHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.NativeMemoryBudget;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.MicrosecondClockImpl;
import io.questdb.std.datetime.nanotime.NanosecondClockImpl;
import io.questdb.std.str.AbstractCharSequence;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static io.questdb.cairo.SymbolMapWriter.hasSymbolCount;
import static io.questdb.cairo.SymbolMapWriter.keyToOffset;
import static io.questdb.cairo.TableUtils.COLUMN_NAME_TXN_NONE;
import static io.questdb.cairo.TableUtils.offsetFileName;

public class SymbolMapTest extends AbstractCairoTest {
    private final static SymbolValueCountCollector NOOP_COLLECTOR = (_, _) -> {
    };

    public static void create(Path path, CharSequence name, int symbolCapacity, boolean useCache) {
        int plen = path.size();
        try {
            try (
                    MemoryCMARW mem = Vm.getSmallCMARWInstance(
                            configuration.getFilesFacade(),
                            path.concat(name).put(".o").$(),
                            MemoryTag.MMAP_DEFAULT,
                            configuration.getWriterFileOpenOpts()
                    )
            ) {
                mem.putInt(symbolCapacity);
                mem.putBool(useCache);
                mem.jumpTo(SymbolMapWriter.HEADER_SIZE);
            }

            configuration.getFilesFacade().touch(path.trimTo(plen).concat(name).put(".c").$());
            BitmapIndexTest.create(configuration, path.trimTo(plen), name, 4);
        } finally {
            path.trimTo(plen);
        }
    }

    @Test
    public void testCacheFlagChangeKeepsViewHashesRight() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                createMap(path, "x", "v", 3, -1, 0);
                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(new NativeMemoryBudget(1024 * 1024));
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 3, pool, 0);
                        SymbolMapWriter writer = new SymbolMapWriter(configuration, path, "x", COLUMN_NAME_TXN_NONE, 3, -1, NOOP_COLLECTOR, -1)
                ) {
                    StaticSymbolTable view = reader.newSymbolTableView();
                    Assert.assertEquals("v0".hashCode(), Chars.hashCode(view.valueOf(0)));

                    writer.updateCacheFlag(false);
                    reader.of(configuration, path, "x", COLUMN_NAME_TXN_NONE, 3, pool, 0);
                    Assert.assertFalse(reader.isCached());
                    Assert.assertEquals("v1".hashCode(), Chars.hashCode(view.valueOf(1)));
                    Assert.assertEquals("v2".hashCode(), Chars.hashCode(view.valueOf(2)));

                    writer.updateCacheFlag(true);
                    reader.of(configuration, path, "x", COLUMN_NAME_TXN_NONE, 3, pool, 0);
                    Assert.assertTrue(reader.isCached());
                    Assert.assertEquals("v1".hashCode(), Chars.hashCode(view.valueOf(1)));
                    Assert.assertEquals("v2".hashCode(), Chars.hashCode(view.valueOf(2)));
                }
            }
        });
    }

    @Test
    public void testNoCacheReadsTouchNoCacheState() throws Exception {
        assertMemoryLeak(() -> {
            final int count = 3;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", 128, false);
                try (SymbolMapWriter writer = new SymbolMapWriter(configuration, path, "x", COLUMN_NAME_TXN_NONE, 0, -1, NOOP_COLLECTOR, -1)) {
                    for (int key = 0; key < count; key++) {
                        Assert.assertEquals(key, writer.put("v" + key));
                    }
                }
                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(new NativeMemoryBudget(1024 * 1024));
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, count, pool, 0)
                ) {
                    Assert.assertFalse(reader.isCached());
                    StaticSymbolTable view = reader.newSymbolTableView();
                    for (int key = 0; key < count; key++) {
                        final String expected = "v" + key;
                        for (SymbolTable table : new SymbolTable[]{reader, view}) {
                            TestUtils.assertEquals(expected, table.valueOf(key));
                            Assert.assertEquals(expected.hashCode(), Chars.hashCode(table.valueOf(key)));
                            TestUtils.assertEquals(expected, table.valueBOf(key));
                            Assert.assertEquals(expected.hashCode(), Chars.hashCode(table.valueBOf(key)));
                        }
                        Assert.assertFalse(reader.hasValueHash(key));
                    }
                    for (SymbolTable table : new SymbolTable[]{reader, view}) {
                        for (int key : new int[]{-1, count}) {
                            Assert.assertNull(table.valueOf(key));
                            Assert.assertNull(table.valueBOf(key));
                        }
                    }
                    Assert.assertEquals(0, reader.getCacheSize());
                    Assert.assertEquals(0, pool.getBudget().getUsedBytes());
                }
            }
        });
    }

    @Test
    public void testSharedCacheConcurrentFirstReadTakesOneReference() throws Exception {
        assertMemoryLeak(() -> {
            final int threadCount = 4;
            final int[] keys = {0, 1, 4097};
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", 8192, true);
                try (SymbolMapWriter writer = new SymbolMapWriter(configuration, path, "x", COLUMN_NAME_TXN_NONE, 0, -1, NOOP_COLLECTOR, -1)) {
                    for (int key = 0; key < 4098; key++) {
                        writer.put("s" + key);
                    }
                }
                NativeMemoryBudget budget = new NativeMemoryBudget(1024 * 1024);
                try (SymbolMapCachePool pool = new SymbolMapCachePool(budget)) {
                    for (int round = 0; round < 200; round++) {
                        try (SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 4098, pool, 0)) {
                            ObjList<SymbolTable> views = new ObjList<>();
                            for (int t = 0; t < threadCount; t++) {
                                views.add(reader.newSymbolTableView());
                            }
                            TestUtils.runConcurrently(threadCount, t -> {
                                SymbolTable view = views.getQuick(t);
                                for (int key : keys) {
                                    TestUtils.assertEquals("s" + key, view.valueOf(key));
                                }
                            });
                            Assert.assertEquals(1, pool.getEntryCount());
                        }
                        Assert.assertEquals(0, pool.getEntryCount());
                        Assert.assertEquals(0, budget.getUsedBytes());
                    }
                }
            }
        });
    }

    @Test
    public void testSharedCacheBudgetStopKeepsLoadedValuesAndLogsOnce() throws Exception {
        assertMemoryLeak(() -> {
            final int keys = SymbolMapSegments.SEGMENT_KEYS;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                createMap(path, "x", "v", 3 * keys, -1, 0);
                createMap(path, "y", "w", keys, -1, 0);
                NativeMemoryBudget budget = new NativeMemoryBudget(1024 * 1024);
                LogCapture logs = new LogCapture();
                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(budget);
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 3 * keys, pool, 0)
                ) {
                    logs.start();
                    DirectString mapped = new DirectString();
                    TestUtils.assertEquals("v0", reader.valueOf(0));
                    final long usedBytes = budget.getUsedBytes();
                    budget.setLimit(usedBytes);
                    // The refused read stops the cache, and the next STOPPED_CACHE_SKIPPED_LOADS reads come from
                    // the files, even for key 1, which the cache loaded before it stopped.
                    final int skippedLoads = SymbolMapReaderImpl.STOPPED_CACHE_SKIPPED_LOADS;
                    for (int i = 0; i <= skippedLoads; i++) {
                        final int key = i % 2 == 0 ? keys : 1;
                        CharSequence value = reader.valueOf(key);
                        TestUtils.assertEquals("v" + key, value);
                        Assert.assertEquals(address(reader.valueOf(key, mapped)), address(value));
                    }
                    // The stopped cache keeps what it loaded: the next read looks it up and finds key 1.
                    CharSequence cached = reader.valueOf(1);
                    TestUtils.assertEquals("v1", cached);
                    Assert.assertNotEquals(address(reader.valueOf(1, mapped)), address(cached));
                    Assert.assertEquals(keys, reader.getCacheSize());
                    Assert.assertEquals(usedBytes, budget.getUsedBytes());

                    // A miss without room starts the countdown again. Room for the refused segment admits
                    // it once the countdown ends.
                    TestUtils.assertEquals("v" + keys, reader.valueOf(keys));
                    budget.setLimit(1024 * 1024);
                    for (int i = 0; i < skippedLoads; i++) {
                        CharSequence skipped = reader.valueOf(2 * keys);
                        TestUtils.assertEquals("v" + (2 * keys), skipped);
                        Assert.assertEquals(address(reader.valueOf(2 * keys, mapped)), address(skipped));
                    }
                    Assert.assertEquals(keys, reader.getCacheSize());
                    CharSequence resumed = reader.valueOf(2 * keys);
                    TestUtils.assertEquals("v" + (2 * keys), resumed);
                    Assert.assertNotEquals(address(reader.valueOf(2 * keys, mapped)), address(resumed));
                    Assert.assertEquals(2 * keys, reader.getCacheSize());
                    Assert.assertEquals(reader.getCacheAllocatedBytes(), budget.getUsedBytes());

                    budget.setLimit(budget.getUsedBytes());
                    TestUtils.assertEquals("v" + keys, reader.valueOf(keys));
                    Assert.assertEquals(2 * keys, reader.getCacheSize());
                    logs.drain();
                    logs.assertOnlyOnce("symbol cache stopped admitting new values.*column=x, reason=budget");

                    reader.of(configuration, path, "y", COLUMN_NAME_TXN_NONE, keys, pool, 0);
                    Assert.assertEquals(0, budget.getUsedBytes());
                    TestUtils.assertEquals("w0", reader.valueOf(0));
                    Assert.assertEquals(keys, reader.getCacheSize());
                } finally {
                    logs.stop();
                }
                Assert.assertEquals(0, budget.getUsedBytes());
            }
        });
    }

    @Test
    public void testSharedCacheBusyViewLoadsOnNextMiss() throws Exception {
        assertMemoryLeak(() -> {
            final int keys = SymbolMapSegments.SEGMENT_KEYS;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                createMap(path, "x", "v", 4 * keys, -1, 0);
                ProbeBudget budget = new ProbeBudget(1024 * 1024);
                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(budget);
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 4 * keys, pool, 0)
                ) {
                    final SymbolTable view = reader.newSymbolTableView();
                    final DirectString mapped = new DirectString();
                    final boolean[] isViewRead = {false};
                    // The reader's load holds the cache lock while it reserves memory, so the view's
                    // load finds the cache busy and the view reads the value from the files.
                    budget.onReserve = () -> {
                        final CharSequence value = view.valueOf(2 * keys);
                        TestUtils.assertEquals("v" + (2 * keys), value);
                        Assert.assertEquals(address(reader.valueOf(2 * keys, mapped)), address(value));
                        isViewRead[0] = true;
                    };
                    TestUtils.assertEquals("v0", reader.valueOf(0));
                    Assert.assertTrue(isViewRead[0]);
                    Assert.assertEquals(keys, reader.getCacheSize());

                    // A busy cache still fills: the view's next miss loads its segment.
                    final CharSequence loaded = view.valueOf(3 * keys);
                    TestUtils.assertEquals("v" + (3 * keys), loaded);
                    Assert.assertNotEquals(address(reader.valueOf(3 * keys, mapped)), address(loaded));
                    Assert.assertEquals(2 * keys, reader.getCacheSize());
                }
                Assert.assertEquals(0, budget.getUsedBytes());
            }
        });
    }

    @Test
    public void testSharedCacheConcurrentLoads() throws Exception {
        assertMemoryLeak(() -> {
            final int count = 5000;
            final long seed = System.nanoTime();
            LOG.info().$("testSharedCacheConcurrentLoads [seed=").$(seed).I$();
            try (Path path = new Path().of(configuration.getDbRoot())) {
                createMap(path, "x", "s", count, -1, 0);
                NativeMemoryBudget budget = new NativeMemoryBudget(16 * 1024 * 1024);
                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(budget);
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, count, pool, 0)
                ) {
                    ObjList<SymbolTable> views = new ObjList<>();
                    for (int t = 0; t < 8; t++) {
                        views.add(reader.newSymbolTableView());
                    }
                    TestUtils.runConcurrently(8, t -> {
                        Rnd rnd = new Rnd(seed, t);
                        SymbolTable view = views.getQuick(t);
                        for (int i = 0; i < 20_000; i++) {
                            int key = rnd.nextInt(count);
                            TestUtils.assertEquals("s" + key, view.valueOf(key));
                        }
                    });
                    for (int key = 0; key < count; key++) {
                        TestUtils.assertEquals("s" + key, reader.valueOf(key));
                    }
                    Assert.assertEquals(count, reader.getCacheSize());
                    Assert.assertEquals(reader.getCacheAllocatedBytes(), budget.getUsedBytes());
                }
                Assert.assertEquals(0, budget.getUsedBytes());
            }
        });
    }

    @Test
    public void testSharedCacheGrowingDictionaryChargesAboutItsSize() throws Exception {
        assertMemoryLeak(() -> {
            final int count = 10 * SymbolMapSegments.SEGMENT_KEYS;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                createMap(path, "x", "value", count, -1, 0);
                NativeMemoryBudget budget = new NativeMemoryBudget(1024 * 1024);
                try (
                        SymbolMapReaderImpl source = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, count);
                        SymbolMapSegments loadedAtOnce = new SymbolMapSegments(budget);
                        SymbolMapSegments loadedAsAdded = new SymbolMapSegments(budget)
                ) {
                    MemoryR offsets = source.getSymbolOffsetsColumn();
                    MemoryR chars = source.getSymbolValuesColumn();
                    for (int key = 0; key < count; key += SymbolMapSegments.SEGMENT_KEYS) {
                        Assert.assertEquals(SymbolMapSegments.LOADED, loadedAtOnce.load(key, count, offsets, chars));
                    }
                    // A reader of the newest row loads each key as the writer adds it.
                    for (int key = 0; key < count; key++) {
                        Assert.assertEquals(SymbolMapSegments.LOADED, loadedAsAdded.load(key, key + 1, offsets, chars));
                    }
                    DirectString view = new DirectString();
                    for (int key = 0; key < count; key++) {
                        TestUtils.assertEquals(source.valueOf(key), loadedAsAdded.get(key, view));
                    }
                    // Allowed extra: the eighth of slack per segment, the first segment's first block and the
                    // directories it outgrew.
                    final long atOnce = loadedAtOnce.allocatedBytes();
                    final long asAdded = loadedAsAdded.allocatedBytes();
                    Assert.assertTrue(asAdded + " bytes loaded as added, " + atOnce + " at once", asAdded < atOnce * 1.2);
                }
                Assert.assertEquals(0, budget.getUsedBytes());
            }
        });
    }

    @Test
    public void testSharedCacheLoadsWholeSegmentOnFirstRead() throws Exception {
        assertMemoryLeak(() -> {
            final int keys = SymbolMapSegments.SEGMENT_KEYS;
            final int count = 2 * keys + 10;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                createMap(path, "x", "v", count, -1, 0);
                NativeMemoryBudget budget = new NativeMemoryBudget(1024 * 1024);
                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(budget);
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, count, pool, 0);
                        SymbolMapReaderImpl other = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, count, pool, 0)
                ) {
                    DirectString mapped = new DirectString();
                    TestUtils.assertEquals("v" + (keys + 1), reader.valueOf(keys + 1));
                    Assert.assertEquals(keys, reader.getCacheSize());
                    Assert.assertEquals(reader.getCacheAllocatedBytes(), budget.getUsedBytes());
                    final long allocatedBytes = reader.getCacheAllocatedBytes();
                    long previous = 0;
                    for (int key = keys; key < 2 * keys; key++) {
                        CharSequence value = reader.valueOf(key);
                        TestUtils.assertEquals("v" + key, value);
                        Assert.assertNotEquals(address(reader.valueOf(key, mapped)), address(value));
                        if (previous != 0) {
                            Assert.assertEquals(previous + 4 + 2L * ("v" + (key - 1)).length(), address(value));
                        }
                        previous = address(value);
                    }
                    Assert.assertEquals(keys, reader.getCacheSize());
                    Assert.assertEquals(allocatedBytes, reader.getCacheAllocatedBytes());
                    Assert.assertEquals(address(reader.valueOf(keys)), address(other.valueOf(keys)));
                    Assert.assertEquals(keys, other.getCacheSize());

                    TestUtils.assertEquals("v" + (count - 1), other.valueOf(count - 1));
                    Assert.assertEquals(keys + 10, reader.getCacheSize());
                    TestUtils.assertEquals("v0", reader.valueOf(0));
                    Assert.assertEquals(count, reader.getCacheSize());
                    Assert.assertEquals(reader.getCacheAllocatedBytes(), budget.getUsedBytes());
                }
                Assert.assertEquals(0, budget.getUsedBytes());
            }
        });
    }

    @Test
    public void testSharedCacheOomStopsAdmissionAndLogsOnce() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                createMap(path, "x", "s", 8, -1, 0);
                NativeMemoryBudget budget = new NativeMemoryBudget(1024 * 1024);
                LogCapture logs = new LogCapture();
                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(budget);
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 8, pool, 0)
                ) {
                    long limit = Unsafe.getRssMemLimit();
                    logs.start();
                    try {
                        Unsafe.setRssMemLimit(Unsafe.getRssMemUsed());
                        for (int key = 0; key < 8; key++) {
                            TestUtils.assertEquals("s" + key, reader.valueOf(key));
                        }
                    } finally {
                        Unsafe.setRssMemLimit(limit);
                    }
                    // the stop outlives the memory shortage, even once the budget gains room
                    Assert.assertTrue(budget.tryReserve(1));
                    budget.release(1);
                    for (int key = 0; key < 8; key++) {
                        TestUtils.assertEquals("s" + key, reader.valueBOf(key));
                    }
                    Assert.assertEquals(0, reader.getCacheSize());
                    Assert.assertEquals(0, reader.getCacheAllocatedBytes());
                    Assert.assertEquals(0, budget.getUsedBytes());
                    logs.drain();
                    logs.assertOnlyOnce("symbol cache stopped admitting new values.*column=x, reason=oom");
                } finally {
                    logs.stop();
                }
            }
        });
    }

    @Test
    public void testSharedCachePartialSegmentGrowth() throws Exception {
        assertMemoryLeak(() -> {
            final int keys = SymbolMapSegments.SEGMENT_KEYS;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                createMap(path, "x", "v", keys + 1, 100, 4096);
                NativeMemoryBudget budget = new NativeMemoryBudget(1024 * 1024);
                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(budget);
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 3, pool, 0);
                        SymbolMapReaderImpl older = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 3, pool, 0)
                ) {
                    StaticSymbolTable view = reader.newSymbolTableView();
                    CharSequence retained = view.valueOf(0);
                    TestUtils.assertEquals("v0", retained);
                    Assert.assertEquals(3, reader.getCacheSize());
                    final long inPlaceBytes = reader.getCacheAllocatedBytes();
                    final long inPlaceAddress = address(retained);

                    reader.updateSymbolCount(6);
                    TestUtils.assertEquals("v5", reader.valueOf(5));
                    Assert.assertEquals(6, reader.getCacheSize());
                    Assert.assertEquals(inPlaceBytes, reader.getCacheAllocatedBytes());
                    Assert.assertEquals(inPlaceAddress, address(reader.valueOf(0)));
                    Assert.assertNull(older.valueOf(5));
                    Assert.assertEquals(inPlaceAddress, address(older.valueOf(0)));

                    reader.updateSymbolCount(keys);
                    String longValue = "v100" + "x".repeat(4096);
                    TestUtils.assertEquals(longValue, reader.valueOf(100));
                    Assert.assertEquals(keys, reader.getCacheSize());
                    Assert.assertTrue(reader.getCacheAllocatedBytes() > inPlaceBytes);
                    Assert.assertNotEquals(inPlaceAddress, address(reader.valueOf(0)));
                    TestUtils.assertEquals("v0", retained);
                    TestUtils.assertEquals("v0", reader.valueOf(0));
                    TestUtils.assertEquals("v5", reader.valueOf(5));
                    Assert.assertEquals(reader.getCacheAllocatedBytes(), budget.getUsedBytes());

                    reader.updateSymbolCount(keys + 1);
                    TestUtils.assertEquals("v" + keys, reader.valueOf(keys));
                    Assert.assertEquals(keys + 1, reader.getCacheSize());
                    TestUtils.assertEquals("v0", reader.valueOf(0));
                    Assert.assertEquals(reader.getCacheAllocatedBytes(), budget.getUsedBytes());
                }
                Assert.assertEquals(0, budget.getUsedBytes());
            }
        });
    }

    @Test
    public void testSharedCachePublishesAfterCopy() throws Exception {
        assertMemoryLeak(() -> {
            final int keys = SymbolMapSegments.SEGMENT_KEYS;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                createMap(path, "x", "v", keys, 100, 4096);
                NativeMemoryBudget budget = new NativeMemoryBudget(1024 * 1024);
                try (SymbolMapReaderImpl source = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, keys)) {
                    MemoryR offsets = source.getSymbolOffsetsColumn();
                    MemoryR chars = source.getSymbolValuesColumn();
                    DirectString view = new DirectString();
                    int[] loadingKey = {0};
                    int[] symbolCount = {3};
                    long[] publishedAddress = {0};
                    int[] copies = {0};
                    try (SymbolMapSegments segments = new SymbolMapSegments(budget) {
                        @Override
                        protected void publish(long slotAddress, long slot) {
                            copies[0]++;
                            Assert.assertNull(get(loadingKey[0], view));
                            if (publishedAddress[0] != 0) {
                                Assert.assertEquals(publishedAddress[0], address(get(0, view)));
                            }
                            Assert.assertEquals(NOT_LOADED, load(loadingKey[0], keys, offsets, chars));
                            super.publish(slotAddress, slot);
                            for (int k = 0; k < symbolCount[0]; k++) {
                                TestUtils.assertEquals(source.valueOf(k), get(k, view));
                            }
                        }
                    }) {
                        Assert.assertEquals(SymbolMapSegments.LOADED, segments.load(0, symbolCount[0], offsets, chars));
                        Assert.assertEquals(1, copies[0]);
                        publishedAddress[0] = address(segments.get(0, view));
                        loadingKey[0] = 5;
                        symbolCount[0] = 6;
                        Assert.assertEquals(SymbolMapSegments.LOADED, segments.load(5, symbolCount[0], offsets, chars));
                        Assert.assertEquals(2, copies[0]);
                        Assert.assertEquals(publishedAddress[0], address(segments.get(0, view)));
                        TestUtils.assertEquals("v5", segments.get(5, view));
                        loadingKey[0] = 200;
                        symbolCount[0] = keys;
                        Assert.assertEquals(SymbolMapSegments.LOADED, segments.load(200, symbolCount[0], offsets, chars));
                        Assert.assertEquals(3, copies[0]);
                        Assert.assertNotEquals(publishedAddress[0], address(segments.get(0, view)));
                        TestUtils.assertEquals("v200", segments.get(200, view));
                        Assert.assertEquals(SymbolMapSegments.LOADED, segments.load(200, keys, offsets, chars));
                        Assert.assertEquals(3, copies[0]);
                    }
                    Assert.assertEquals(0, budget.getUsedBytes());
                }
            }
        });
    }

    @Test
    public void testSharedCacheResumesWhenBudgetHasRoom() throws Exception {
        assertMemoryLeak(() -> {
            final int keys = SymbolMapSegments.SEGMENT_KEYS;
            final int count = 3 * keys;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                createMap(path, "x", "v", count, -1, 0);
                int[] reservations = {0};
                boolean[] isRoomTakenAfterCheck = {false};
                NativeMemoryBudget budget = new NativeMemoryBudget(1024 * 1024) {
                    @Override
                    public boolean hasRoomFor(long bytes) {
                        if (isRoomTakenAfterCheck[0]) {
                            isRoomTakenAfterCheck[0] = false;
                            return true;
                        }
                        return super.hasRoomFor(bytes);
                    }

                    @Override
                    public boolean tryReserve(long bytes) {
                        reservations[0]++;
                        return super.tryReserve(bytes);
                    }
                };
                try (SymbolMapReaderImpl source = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, count)) {
                    MemoryR offsets = source.getSymbolOffsetsColumn();
                    MemoryR chars = source.getSymbolValuesColumn();
                    DirectString view = new DirectString();
                    SymbolMapSegments segments = new SymbolMapSegments(budget);
                    try {
                        Assert.assertEquals(SymbolMapSegments.LOADED, segments.load(0, count, offsets, chars));
                        budget.setLimit(budget.getUsedBytes());
                        Assert.assertEquals(SymbolMapSegments.STOPPED, segments.load(keys, count, offsets, chars));
                        Assert.assertEquals(SymbolMapSegments.STOP_BUDGET, segments.getStopReason());

                        // One byte of room is less than the refused segment, so the cache does not try again.
                        budget.setLimit(budget.getUsedBytes() + 1);
                        final int attempts = reservations[0];
                        Assert.assertEquals(SymbolMapSegments.NOT_LOADED, segments.load(keys, count, offsets, chars));
                        Assert.assertEquals(attempts, reservations[0]);

                        isRoomTakenAfterCheck[0] = true;
                        Assert.assertEquals(SymbolMapSegments.NOT_LOADED, segments.load(keys, count, offsets, chars));
                        Assert.assertEquals(attempts, reservations[0]);
                        Assert.assertNull(segments.get(keys, view));

                        budget.setLimit(1024 * 1024);
                        Assert.assertEquals(SymbolMapSegments.LOADED, segments.load(keys, count, offsets, chars));
                        TestUtils.assertEquals(source.valueOf(keys), segments.get(keys, view));
                        Assert.assertEquals(2 * keys, segments.size());

                        // Only the first stop reports STOPPED.
                        budget.setLimit(budget.getUsedBytes());
                        Assert.assertEquals(SymbolMapSegments.NOT_LOADED, segments.load(2 * keys, count, offsets, chars));
                        Assert.assertNull(segments.get(2 * keys, view));
                        Assert.assertEquals(segments.allocatedBytes(), budget.getUsedBytes());
                    } finally {
                        segments.close();
                    }
                    budget.setLimit(1024 * 1024);
                    Assert.assertEquals(SymbolMapSegments.NOT_LOADED, segments.load(0, count, offsets, chars));
                    Assert.assertEquals(0, segments.allocatedBytes());
                }
                Assert.assertEquals(0, budget.getUsedBytes());
            }
        });
    }

    @Test
    public void testSharedCacheSegmentBeyondLimitStops() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                createMap(path, "x", "v", 2, 1, 4096);
                NativeMemoryBudget budget = new NativeMemoryBudget(1024 * 1024);
                try (
                        SymbolMapReaderImpl source = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 2);
                        SymbolMapSegments segments = new SymbolMapSegments(budget, 1024)
                ) {
                    MemoryR offsets = source.getSymbolOffsetsColumn();
                    MemoryR chars = source.getSymbolValuesColumn();
                    DirectString view = new DirectString();
                    Assert.assertEquals(SymbolMapSegments.STOPPED, segments.load(0, 2, offsets, chars));
                    Assert.assertEquals(SymbolMapSegments.STOP_BUDGET, segments.getStopReason());
                    budget.setLimit(2 * 1024 * 1024);
                    Assert.assertEquals(SymbolMapSegments.NOT_LOADED, segments.load(0, 2, offsets, chars));
                    Assert.assertNull(segments.get(0, view));
                    Assert.assertEquals(0, segments.size());
                }
                Assert.assertEquals(0, budget.getUsedBytes());
            }
        });
    }

    @Test
    public void testSharedCacheStoppedViewAsksToResumeOncePerSkippedLoads() throws Exception {
        assertMemoryLeak(() -> {
            final int skippedLoads = SymbolMapReaderImpl.STOPPED_CACHE_SKIPPED_LOADS;
            final int count = 3 * skippedLoads;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                createMap(path, "x", "v", count, -1, 0);
                // A one-byte limit refuses the first allocation, which stops the cache.
                ProbeBudget budget = new ProbeBudget(1);
                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(budget);
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, count, pool, 0)
                ) {
                    for (int key = 0; key < count; key++) {
                        TestUtils.assertEquals("v" + key, reader.valueOf(key));
                    }
                    Assert.assertEquals(0, reader.getCacheSize());
                    // Read 1 stops the cache. Each check for room follows skippedLoads reads from the files,
                    // so reads 2 + skippedLoads and 3 + 2 * skippedLoads check, out of 3 * skippedLoads.
                    Assert.assertEquals(2, budget.roomChecks);

                    // The reads after the second check leave this many loads to skip.
                    final int skipsLeft = skippedLoads - (count - (3 + 2 * skippedLoads));
                    Assert.assertEquals(3, skipsLeft);

                    // With room, the next check resumes the cache and loads the segment of the key it misses.
                    budget.setLimit(1024 * 1024);
                    for (int key = 1; key <= skipsLeft; key++) {
                        TestUtils.assertEquals("v" + key, reader.valueOf(key));
                    }
                    Assert.assertEquals(2, budget.roomChecks);
                    Assert.assertEquals(0, reader.getCacheSize());
                    TestUtils.assertEquals("v" + (skipsLeft + 1), reader.valueOf(skipsLeft + 1));
                    // load() checks for room once before it takes the lock and once more under it.
                    Assert.assertEquals(4, budget.roomChecks);
                    Assert.assertEquals(SymbolMapSegments.SEGMENT_KEYS, reader.getCacheSize());
                }
                Assert.assertEquals(0, budget.getUsedBytes());
            }
        });
    }

    @Test
    public void testSharedCacheValueFormats() throws Exception {
        assertMemoryLeak(() -> {
            final int keys = SymbolMapSegments.SEGMENT_KEYS;
            ObjList<String> values = new ObjList<>("", "界", "😀", "a".repeat(30), "b".repeat(31));
            for (int key = values.size(); key < keys + 2; key++) {
                values.add(key == keys - 1 || key == keys ? "c".repeat(65_536) + key : "k" + key);
            }
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", 2 * keys, true);
                try (SymbolMapWriter writer = new SymbolMapWriter(configuration, path, "x", COLUMN_NAME_TXN_NONE, 0, -1, NOOP_COLLECTOR, -1)) {
                    Assert.assertEquals(SymbolTable.VALUE_IS_NULL, writer.put(null));
                    for (int key = 0; key < values.size(); key++) {
                        Assert.assertEquals(key, writer.put(values.getQuick(key)));
                    }
                }
                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(new NativeMemoryBudget(1024 * 1024));
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, values.size(), pool, 0)
                ) {
                    ObjList<StaticSymbolTable> views = new ObjList<>(reader, reader.newSymbolTableView());
                    for (int v = 0; v < views.size(); v++) {
                        StaticSymbolTable view = views.getQuick(v);
                        Assert.assertNull(view.valueOf(SymbolTable.VALUE_IS_NULL));
                        Assert.assertNull(view.valueOf(values.size()));
                        for (int key = 0; key < values.size(); key++) {
                            int next = (key + 1) % values.size();
                            CharSequence a = view.valueOf(key);
                            CharSequence b = view.valueBOf(next);
                            TestUtils.assertEquals(values.getQuick(key), a);
                            TestUtils.assertEquals(values.getQuick(next), b);
                            Assert.assertEquals(values.getQuick(key).hashCode(), Chars.hashCode(a));
                            Assert.assertEquals(key, view.keyOf(a));
                            TestUtils.assertEquals(values.getQuick(key), a);
                            TestUtils.assertEquals(values.getQuick(next), b);
                        }
                    }
                    Assert.assertEquals(values.size(), reader.getCacheSize());
                }
            }
        });
    }

    @Test
    public void testSharedCacheRetainedOnlyByReadersThatRead() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", 8, true);
                try (SymbolMapWriter writer = new SymbolMapWriter(configuration, path, "x", COLUMN_NAME_TXN_NONE, 0, -1, NOOP_COLLECTOR, -1)) {
                    writer.put("aaaa");
                    writer.put("bbbb");
                }
                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(new NativeMemoryBudget(1024 * 1024));
                        SymbolMapReaderImpl unread = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 2, pool, 0)
                ) {
                    Assert.assertEquals(0, pool.getEntryCount());
                    Assert.assertEquals(1, unread.keyOf("bbbb"));
                    TestUtils.assertEquals("aaaa", unread.valueOf(0, new DirectString()));
                    Assert.assertNull(unread.valueOf(SymbolTable.VALUE_IS_NULL));
                    Assert.assertNull(unread.valueOf(2));
                    Assert.assertEquals(0, pool.getEntryCount());

                    try (SymbolMapReaderImpl read = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 2, pool, 0)) {
                        TestUtils.assertEquals("aaaa", read.valueOf(0));
                        Assert.assertEquals(1, pool.getEntryCount());
                    }
                    Assert.assertEquals(0, pool.getEntryCount());

                    TestUtils.assertEquals("bbbb", unread.valueBOf(1));
                    Assert.assertEquals(1, pool.getEntryCount());
                    Assert.assertEquals(2, unread.getCacheSize());

                    unread.of(configuration, path, "x", COLUMN_NAME_TXN_NONE, 2, pool, 0);
                    Assert.assertEquals(0, pool.getEntryCount());
                    TestUtils.assertEquals("aaaa", unread.newSymbolTableView().valueOf(0));
                    Assert.assertEquals(1, pool.getEntryCount());
                }
            }
        });
    }

    @Test
    public void testStaticSymbolKeysTopUpLeavesSharedCacheAlone() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                createMap(path, "x", "v", 5, -1, 0);
                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(new NativeMemoryBudget(1024 * 1024));
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 2, pool, 0)
                ) {
                    CharSequenceHashSet values = new CharSequenceHashSet();
                    values.add("v1");
                    values.add("v2");
                    values.add("v3");
                    StaticSymbolKeys keys = new StaticSymbolKeys();
                    Assert.assertTrue(keys.of(reader, values));
                    reader.updateSymbolCount(3);
                    Assert.assertFalse(keys.of(reader, values));
                    assertKeys(keys, 1, 2);
                    Assert.assertEquals(0, reader.getCacheSize());
                    Assert.assertEquals(0, pool.getBudget().getUsedBytes());

                    CharSequence held = reader.valueOf(0);
                    Assert.assertTrue(reader.getCacheSize() > 0);
                    reader.updateSymbolCount(4);
                    Assert.assertFalse(keys.of(reader, values));
                    assertKeys(keys, 1, 2, 3);
                    TestUtils.assertEquals("v0", held);
                }
            }
        });
    }

    @Test
    public void testSymbolTableViewsKeepValueHashes() throws Exception {
        assertMemoryLeak(() -> {
            // an empty value hashes to 0
            ObjList<String> values = new ObjList<>("a".repeat(30), "b".repeat(31), "");
            ObjList<String> others = new ObjList<>("x", "y", "z");
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", 8, true);
                try (SymbolMapWriter writer = new SymbolMapWriter(configuration, path, "x", COLUMN_NAME_TXN_NONE, 0, -1, NOOP_COLLECTOR, -1)) {
                    for (int i = 0; i < values.size(); i++) {
                        writer.put(values.getQuick(i));
                    }
                }
                create(path, "y", 8, true);
                try (SymbolMapWriter writer = new SymbolMapWriter(configuration, path, "y", COLUMN_NAME_TXN_NONE, 0, -1, NOOP_COLLECTOR, -1)) {
                    for (int i = 0; i < others.size(); i++) {
                        writer.put(others.getQuick(i));
                    }
                }
                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(new NativeMemoryBudget(1024 * 1024));
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, values.size(), pool, 0)
                ) {
                    for (int key = 0; key < values.size(); key++) {
                        final int expected = values.getQuick(key).hashCode();
                        Assert.assertFalse(reader.hasValueHash(key));
                        for (int read = 0; read < 2; read++) {
                            CharSequence value = reader.valueOf(key);
                            Assert.assertTrue(DirectString.isRawView(value));
                            Assert.assertEquals(expected, Chars.hashCode(value));
                            Assert.assertTrue(reader.hasValueHash(key));
                        }
                        Assert.assertEquals(expected, Chars.hashCode(reader.valueBOf(key)));
                    }
                    Assert.assertEquals(values.size(), reader.getCacheSize());

                    // Both flyweights read the stored hash instead of hashing the chars.
                    reader.putValueHash(1, 42);
                    CharSequence a = reader.valueOf(1);
                    Assert.assertEquals(42, Chars.hashCode(a));
                    Assert.assertEquals(42, Chars.hashCode(reader.valueBOf(1)));
                    // So do the views of other users of the reader.
                    Assert.assertEquals(42, Chars.hashCode(reader.newSymbolTableView().valueOf(1)));
                    // A lookup that finds no value leaves the earlier binding and its key alone.
                    Assert.assertNull(reader.valueOf(values.size()));
                    Assert.assertEquals(42, Chars.hashCode(a));
                    // Rebinding moves the key with the value.
                    Assert.assertEquals(values.getQuick(0).hashCode(), Chars.hashCode(reader.valueOf(0)));
                    Assert.assertEquals(values.getQuick(0).hashCode(), Chars.hashCode(a));
                    // The translator's lookups bind no key.
                    StaticSymbolTable view = reader.newSymbolTableView();
                    Assert.assertEquals(values.getQuick(0).hashCode(), Chars.hashCode(view.valueOf(0)));
                    Assert.assertEquals(values.getQuick(1).hashCode(), Chars.hashCode(view.valueOfOnce(1)));

                    // Reopening the reader on another dictionary drops the stored hashes.
                    reader.of(configuration, path, "y", COLUMN_NAME_TXN_NONE, others.size(), pool, 0);
                    for (int key = 0; key < others.size(); key++) {
                        Assert.assertFalse(reader.hasValueHash(key));
                        Assert.assertEquals(others.getQuick(key).hashCode(), Chars.hashCode(reader.valueOf(key)));
                    }
                }
            }
        });
    }

    @Test
    public void testSymbolTableViewsKeepFirstKeyOfHashSlot() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                // keys 1 and 1,025 share a slot of the 1,024-slot hash array
                createMap(path, "x", "v", 1_026, -1, 0);
                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(new NativeMemoryBudget(1024 * 1024));
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 1_026, pool, 0)
                ) {
                    Assert.assertEquals("v1".hashCode(), Chars.hashCode(reader.valueOf(1)));
                    Assert.assertEquals("v1025".hashCode(), Chars.hashCode(reader.valueBOf(1_025)));
                    Assert.assertTrue(reader.hasValueHash(1));
                    Assert.assertFalse(reader.hasValueHash(1_025));

                    // key 1 keeps the slot for every view of the reader
                    StaticSymbolTable view = reader.newSymbolTableView();
                    Assert.assertEquals("v1025".hashCode(), Chars.hashCode(view.valueOf(1_025)));
                    Assert.assertEquals("v1".hashCode(), Chars.hashCode(view.valueBOf(1)));
                    Assert.assertTrue(reader.hasValueHash(1));
                    Assert.assertFalse(reader.hasValueHash(1_025));
                }
            }
        });
    }

    @Test
    public void testSymbolTableViewsShareValueHashesAcrossThreads() throws Exception {
        assertMemoryLeak(() -> {
            final int count = 3_000;
            final int threadCount = 4;
            final int[] expected = new int[count];
            for (int key = 0; key < count; key++) {
                expected[key] = ("v" + key).hashCode();
            }
            try (Path path = new Path().of(configuration.getDbRoot())) {
                createMap(path, "x", "v", count, -1, 0);
                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(new NativeMemoryBudget(1024 * 1024));
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, count, pool, 0)
                ) {
                    final CyclicBarrier startBarrier = new CyclicBarrier(threadCount);
                    final AtomicInteger errors = new AtomicInteger();
                    final ObjList<Thread> threads = new ObjList<>();
                    for (int t = 0; t < threadCount; t++) {
                        // each thread hashes every key twice through a view of its own, from another first key
                        final StaticSymbolTable view = reader.newSymbolTableView();
                        final int firstKey = t * count / threadCount;
                        final Thread thread = new Thread(() -> {
                            try {
                                startBarrier.await();
                                for (int i = 0; i < 2 * count; i++) {
                                    final int key = (firstKey + i) % count;
                                    if (Chars.hashCode(view.valueOf(key)) != expected[key]) {
                                        errors.incrementAndGet();
                                    }
                                }
                            } catch (Throwable e) {
                                LOG.error().$("hashing thread failed: ").$(e).$();
                                errors.incrementAndGet();
                            }
                        });
                        threads.add(thread);
                        thread.start();
                    }
                    for (int t = 0; t < threadCount; t++) {
                        threads.getQuick(t).join();
                    }
                    Assert.assertEquals(0, errors.get());

                    // the views filled the reader's slots, each with one of the keys that share it
                    for (int slot = 0; slot < 1_024; slot++) {
                        int holderCount = 0;
                        for (int key = slot; key < count; key += 1_024) {
                            if (reader.hasValueHash(key)) {
                                holderCount++;
                            }
                        }
                        Assert.assertEquals("slot " + slot, 1, holderCount);
                    }
                }
            }
        });
    }

    @Test
    public void testRepeatedQueryAllocatesNoValueHashes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (a SYMBOL CACHE, b SYMBOL CACHE)");
            execute("INSERT INTO x SELECT 'k' || (x % 100), 'k' || (x % 10) FROM long_sequence(1_000)");
            // last(b) reads b through a view of its own on every run, and IN hashes those values
            // to look them up in a; every group's last b is one of k0-k9, which 100 rows hold in a
            try (
                    RecordCursorFactory factory = select("SELECT count() FROM x WHERE a IN (SELECT last(b) FROM x GROUP BY a)");
                    TestUtils.ThreadMetricsScope<ThreadMXBean> scope = TestUtils.threadAllocationScope()
            ) {
                // the first round fills the pools the query reuses
                assertCount(factory, 100, 100);
                final ThreadMXBean threadMXBean = scope.getBean();
                final long threadId = Thread.currentThread().threadId();
                final long before = threadMXBean.getThreadAllocatedBytes(threadId);
                assertCount(factory, 1_000, 100);
                final long allocated = threadMXBean.getThreadAllocatedBytes(threadId) - before;
                Assert.assertTrue("1,000 executions allocated " + allocated + " bytes", allocated < 4_000_000);
            }
        });
    }

    @Test
    public void testQueriesMatchCachedSymbolsSharingHashSlots() throws Exception {
        assertMemoryLeak(() -> {
            // keys 1,024 and up share hash slots with lower keys; b numbers its values in the
            // opposite order, so equal values have different keys in a and b
            execute("CREATE TABLE a (s SYMBOL CACHE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b (s SYMBOL CACHE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO a SELECT 'k' || x, (x * 1_000_000)::TIMESTAMP FROM long_sequence(3_000)");
            execute("INSERT INTO b SELECT 'k' || (3_001 - x), x::TIMESTAMP FROM long_sequence(3_000)");

            assertQuery("SELECT count(b.s) FROM a ASOF JOIN b ON (s)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n3000\n");
            assertQuery("""
                    SELECT sum(c) FROM (
                        SELECT count() c FROM a WINDOW JOIN b ON (a.s = b.s)
                        RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING EXCLUDE PREVAILING
                    )""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("sum\n3000\n");
            assertQuery("SELECT count() FROM a WHERE s IN (SELECT s FROM b)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n3000\n");
            assertQuery("SELECT count_distinct(s) FROM (SELECT s FROM a UNION ALL SELECT s FROM b)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count_distinct\n3000\n");
        });
    }

    @Test
    public void testSharedCacheConcurrentStopAndResume() throws Exception {
        assertMemoryLeak(() -> {
            final int count = 16 * SymbolMapSegments.SEGMENT_KEYS;
            final long roomyLimit = 1024 * 1024;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                createMap(path, "x", "v", count, -1, 0);
                // The first allocation is refused, so at least one stop happens whatever the threads do.
                NativeMemoryBudget budget = new NativeMemoryBudget(1);
                LogCapture logs = new LogCapture();
                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(budget);
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, count, pool, 0)
                ) {
                    logs.start();
                    TestUtils.runConcurrently(8, worker -> {
                        SymbolTable view = reader.newSymbolTableView();
                        for (int pass = 0; pass < 10; pass++) {
                            for (int key = 0; key < count; key++) {
                                TestUtils.assertEquals("v" + key, view.valueOf(key));
                            }
                            if (worker == 0) {
                                budget.setLimit(pass % 2 == 0 ? roomyLimit : budget.getUsedBytes());
                            }
                        }
                    });
                    budget.setLimit(roomyLimit);
                    for (int key = 0; key < count; key++) {
                        TestUtils.assertEquals("v" + key, reader.valueOf(key));
                    }
                    Assert.assertEquals(count, reader.getCacheSize());
                    Assert.assertEquals(reader.getCacheAllocatedBytes(), budget.getUsedBytes());
                    logs.drain();
                    logs.assertOnlyOnce("symbol cache stopped admitting new values.*column=x, reason=budget");
                } finally {
                    logs.stop();
                }
                Assert.assertEquals(0, budget.getUsedBytes());
            }
        });
    }

    @Test
    public void testSharedCacheConcurrentStopLogsOnce() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", 8192, true);
                try (SymbolMapWriter writer = new SymbolMapWriter(configuration, path, "x", COLUMN_NAME_TXN_NONE, 0, -1, NOOP_COLLECTOR, -1)) {
                    for (int key = 0; key < 5000; key++) {
                        writer.put("s" + key);
                    }
                }
                LogCapture logs = new LogCapture();
                try {
                    for (boolean isOom : new boolean[]{false, true}) {
                        try (
                                SymbolMapCachePool pool = new SymbolMapCachePool(new NativeMemoryBudget(isOom ? 1024 * 1024 : 1));
                                SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 5000, pool, 0)
                        ) {
                            logs.start();
                            long limit = Unsafe.getRssMemLimit();
                            try {
                                if (isOom) {
                                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed());
                                }
                                TestUtils.runConcurrently(8, worker -> {
                                    SymbolTable view = reader.newSymbolTableView();
                                    for (int key = 4096; key < 5000; key++) {
                                        TestUtils.assertEquals("s" + key, view.valueOf(key));
                                    }
                                });
                            } finally {
                                Unsafe.setRssMemLimit(limit);
                            }
                            TestUtils.assertEquals("s4999", reader.valueOf(4999));
                            TestUtils.assertEquals("s0", reader.valueOf(0));
                            Assert.assertEquals(0, reader.getCacheSize());
                            logs.drain();
                            logs.assertOnlyOnce("symbol cache stopped admitting new values.*column=x, reason=" + (isOom ? "oom" : "budget"));
                        }
                    }
                } finally {
                    logs.stop();
                }
            }
        });
    }

    @Test
    public void testSharedCachePoolAcquireRacesShutdown() throws Exception {
        assertMemoryLeak(() -> {
            NativeMemoryBudget budget = new NativeMemoryBudget(1024 * 1024);
            try (Path path = new Path().of("table"); SymbolMapCachePool pool = new SymbolMapCachePool(budget)) {
                CountDownLatch acquiring = new CountDownLatch(1);
                CountDownLatch closed = new CountDownLatch(1);
                CharSequence column = new AbstractCharSequence() {
                    @Override
                    public char charAt(int index) {
                        acquiring.countDown();
                        try {
                            Assert.assertTrue(closed.await(10, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                        return 's';
                    }

                    @Override
                    public int length() {
                        return 1;
                    }
                };
                TestUtils.runConcurrently(2, worker -> {
                    if (worker == 0) {
                        try (SymbolMapCachePool.Entry entry = pool.acquire(path, column, -1, 0)) {
                            Assert.assertNull(entry);
                        }
                    } else {
                        try {
                            Assert.assertTrue(acquiring.await(10, TimeUnit.SECONDS));
                            pool.close();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        } finally {
                            closed.countDown();
                        }
                    }
                });
                Assert.assertEquals(0, pool.getEntryCount());
                Assert.assertEquals(0, budget.getUsedBytes());
                Assert.assertNull(pool.acquire(path, "s", -1, 0));
            }
        });
    }

    @Test
    public void testSharedCachePoolAcquireRacesLastRelease() throws Exception {
        assertMemoryLeak(() -> {
            NativeMemoryBudget budget = new NativeMemoryBudget(1024 * 1024);
            try (
                    Path dbPath = new Path().of(configuration.getDbRoot());
                    SymbolMapCachePool pool = new SymbolMapCachePool(budget);
                    Path path = new Path().of("table")
            ) {
                createMap(dbPath, "x", "shared", 1, -1, 0);
                final SymbolMapReaderImpl source = new SymbolMapReaderImpl(configuration, dbPath, "x", COLUMN_NAME_TXN_NONE, 1);
                TestUtils.runConcurrently(4, worker -> {
                    DirectString view = new DirectString();
                    for (int i = 0; i < 5000; i++) {
                        try (SymbolMapCachePool.Entry entry = pool.acquire(path, "sym", -1, 0)) {
                            Assert.assertNotNull(entry);
                            entry.getSegments().load(0, 1, source.getSymbolOffsetsColumn(), source.getSymbolValuesColumn());
                            CharSequence value = entry.getSegments().get(0, view);
                            if (value != null) {
                                TestUtils.assertEquals("shared0", value);
                            }
                            try (SymbolMapCachePool.Entry same = pool.acquire(path, "sym", -1, 0)) {
                                Assert.assertSame(entry, same);
                            }
                        }
                    }
                });
                source.close();
                Assert.assertEquals(0, pool.getEntryCount());
                Assert.assertEquals(0, budget.getUsedBytes());
            }
        });
    }

    @Test
    public void testSharedCachePoolCloseKeepsReferencedValues() throws Exception {
        assertMemoryLeak(() -> {
            NativeMemoryBudget budget = new NativeMemoryBudget(1024 * 1024);
            try (
                    Path dbPath = new Path().of(configuration.getDbRoot());
                    SymbolMapCachePool pool = new SymbolMapCachePool(budget);
                    Path path = new Path().of("table");
                    SymbolMapCachePool.Entry first = pool.acquire(path, "sym", -1, 0);
                    SymbolMapCachePool.Entry second = pool.acquire(path, "sym", -1, 0)
            ) {
                Assert.assertSame(first, second);
                createMap(dbPath, "x", "retained", 1, -1, 0);
                try (SymbolMapReaderImpl source = new SymbolMapReaderImpl(configuration, dbPath, "x", COLUMN_NAME_TXN_NONE, 1)) {
                    Assert.assertEquals(
                            SymbolMapSegments.LOADED,
                            first.getSegments().load(0, 1, source.getSymbolOffsetsColumn(), source.getSymbolValuesColumn())
                    );
                }
                DirectString view = new DirectString();
                first.getSegments().get(0, view);
                pool.close();
                pool.clear();
                Assert.assertEquals(0, pool.getEntryCount());
                Assert.assertNull(pool.acquire(path, "sym", -1, 0));
                Assert.assertTrue(budget.getUsedBytes() > 0);
                TestUtils.assertEquals("retained0", view);
                TestUtils.assertEquals("retained0", second.getSegments().get(0, view));
            }
            Assert.assertEquals(0, budget.getUsedBytes());
        });
    }

    @Test
    public void testSharedCachePoolVersionKeys() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    SymbolMapCachePool pool = new SymbolMapCachePool(new NativeMemoryBudget(1024 * 1024));
                    Path path = new Path().of("table");
                    Path otherPath = new Path().of("table:other");
                    SymbolMapCachePool.Entry first = pool.acquire(path, "other:sym", -1, 0);
                    SymbolMapCachePool.Entry other = pool.acquire(otherPath, "sym", -1, 0);
                    SymbolMapCachePool.Entry renamed = pool.acquire(path, "other:sym", 1, 0);
                    SymbolMapCachePool.Entry truncated = pool.acquire(path, "other:sym", -1, 1)
            ) {
                Assert.assertEquals(4, pool.getEntryCount());
                Assert.assertNotSame(first, other);
                Assert.assertNotSame(first, renamed);
                Assert.assertNotSame(first, truncated);
            }
        });
    }

    @Test
    public void testSharedCacheDictionaryScan() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", 8192, true);
                try (SymbolMapWriter writer = new SymbolMapWriter(configuration, path, "x", COLUMN_NAME_TXN_NONE, 0, -1, NOOP_COLLECTOR, -1)) {
                    for (int i = 0; i < 5000; i++) {
                        Assert.assertEquals(i, writer.put("symbol" + i));
                    }
                }
                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(new NativeMemoryBudget(1024 * 1024));
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 5000, pool, 0);
                        SymbolMapReaderImpl older = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 4999, pool, 0)
                ) {
                    Assert.assertEquals(0, reader.getCacheSize());
                    ObjList<StaticSymbolTable> views = new ObjList<>(reader, reader.newSymbolTableView(), older, older.newSymbolTableView());
                    for (int i = 0; i < views.size(); i++) {
                        StaticSymbolTable view = views.getQuick(i);
                        for (int key = 0; key < view.getSymbolCount(); key++) {
                            TestUtils.assertEquals("symbol" + key, view.valueOf(key));
                        }
                        Assert.assertNull(view.valueOf(-1));
                        Assert.assertNull(view.valueOf(view.getSymbolCount()));
                        // the first scan loads every segment, the later ones only read them
                        Assert.assertEquals(5000, reader.getCacheSize());
                        Assert.assertEquals(
                                ((DirectString) reader.valueOf(4096)).lo(),
                                ((DirectString) view.valueOf(4096)).lo()
                        );
                    }
                    Assert.assertTrue(reader.getCacheAllocatedBytes() > 0);
                    long cachedAddress = ((DirectString) reader.valueBOf(4999)).lo();
                    Assert.assertEquals(cachedAddress, ((DirectString) reader.valueOf(4999)).lo());
                    Assert.assertNotEquals(cachedAddress, ((DirectString) reader.valueOf(4999, new DirectString())).lo());
                    StaticSymbolTable worker = reader.newSymbolTableView();
                    CharSequence held = worker.valueOf(4096);
                    reader.valueOf(4097);
                    TestUtils.assertEquals("symbol4096", held);
                    Assert.assertEquals(5000, reader.getCacheSize());
                }
            }
        });
    }

    @Test
    public void testSharedCacheReaderViewsVisibilityAndSparseKeys() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", 128, true);
                try (SymbolMapWriter writer = new SymbolMapWriter(configuration, path, "x", COLUMN_NAME_TXN_NONE, 0, -1, NOOP_COLLECTOR, -1)) {
                    for (int i = 0; i < 10_000; i++) {
                        Assert.assertEquals(i, writer.put("symbol" + i));
                    }
                }
                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(new NativeMemoryBudget(1024 * 1024));
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 10_000, pool, 0);
                        SymbolMapReaderImpl older = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 9999, pool, 0)
                ) {
                    TestUtils.assertEquals("symbol9999", reader.valueOf(9999));
                    final int tailKeys = 10_000 % SymbolMapSegments.SEGMENT_KEYS;
                    Assert.assertEquals(tailKeys, reader.getCacheSize());
                    Assert.assertEquals(0, older.getCacheSize());
                    TestUtils.assertEquals("symbol0", older.valueOf(0));
                    Assert.assertEquals(tailKeys + SymbolMapSegments.SEGMENT_KEYS, older.getCacheSize());
                    Assert.assertEquals(1, pool.getEntryCount());
                    Assert.assertTrue(reader.getCacheAllocatedBytes() < 16 * 1024);
                    Assert.assertNull(older.valueOf(9999));
                    Assert.assertNull(older.newSymbolTableView().valueOf(9999));
                    Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, older.keyOf("symbol9999"));
                    ObjList<SymbolTable> views = new ObjList<>(reader, reader.newSymbolTableView(), older, older.newSymbolTableView());
                    int key = 4096;
                    for (int v = 0; v < views.size(); v++) {
                        SymbolTable view = views.getQuick(v);
                        // Miss/miss, hit/miss, miss/hit, and hit/hit must all preserve A and B.
                        for (int mask = 0; mask < 4; mask++, key += 2) {
                            if ((mask & 1) != 0) {
                                reader.valueOf(key);
                            }
                            if ((mask & 2) != 0) {
                                reader.valueOf(key + 1);
                            }
                            CharSequence a = view.valueOf(key);
                            CharSequence b = view.valueBOf(key + 1);
                            TestUtils.assertEquals("symbol" + key, a);
                            TestUtils.assertEquals("symbol" + (key + 1), b);
                            Assert.assertFalse(((DirectString) a).isStable());
                        }
                    }
                }
                try (SymbolMapReaderImpl standalone = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 10_000)) {
                    TestUtils.assertEquals("symbol9999", standalone.valueOf(9999));
                    Assert.assertEquals(0, standalone.getCacheSize());
                }
            }
        });
    }

    @Test
    public void testSharedCacheReaderWithZeroAndExhaustedBudget() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", 8192, true);
                try (SymbolMapWriter writer = new SymbolMapWriter(configuration, path, "x", COLUMN_NAME_TXN_NONE, 0, -1, NOOP_COLLECTOR, -1)) {
                    for (int key = 0; key < 4097; key++) {
                        writer.put("s" + key);
                    }
                }
                for (long limit : new long[]{0, 1, 1024}) {
                    final boolean isDisabled = limit == 0;
                    NativeMemoryBudget budget = new NativeMemoryBudget(limit);
                    Assert.assertTrue(budget.tryReserve(limit));
                    final long tagBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_SYMBOL_CACHE);
                    try (
                            SymbolMapCachePool pool = new SymbolMapCachePool(budget);
                            SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 4097, pool, 0)
                    ) {
                        SymbolTable view = reader.newSymbolTableView();
                        TestUtils.assertEquals("s0", reader.valueOf(0));
                        TestUtils.assertEquals("s1", reader.valueBOf(1));
                        TestUtils.assertEquals("s4096", reader.valueOf(4096));
                        for (int i = 0; i < 10; i++) {
                            TestUtils.assertEquals("s0", reader.valueOf(0));
                            TestUtils.assertEquals("s4096", reader.valueBOf(4096));
                            TestUtils.assertEquals("s0", view.valueOf(0));
                            TestUtils.assertEquals("s4096", view.valueBOf(4096));
                        }
                        Assert.assertEquals(0, reader.getCacheSize());
                        Assert.assertEquals(0, reader.getCacheAllocatedBytes());
                        Assert.assertEquals(isDisabled ? 0 : 1, pool.getEntryCount());
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_SYMBOL_CACHE) - tagBytes);
                        Assert.assertEquals(limit, budget.getUsedBytes());
                    }
                    budget.release(limit);
                    Assert.assertEquals(0, budget.getUsedBytes());
                }
            }
        });
    }

    @Test
    public void testAppend() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int N = 1000;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", N, true);
                Rnd rnd = new Rnd();

                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    int prev = -1;
                    for (int i = 0; i < N; i++) {
                        CharSequence cs = rnd.nextChars(10);
                        int key = writer.put(cs);
                        Assert.assertEquals(prev + 1, key);
                        Assert.assertEquals(key, writer.put(cs));
                        prev = key;
                    }
                }

                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                N,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    int prev = N - 1;
                    // append second batch and check that symbol keys start with N
                    for (int i = 0; i < N; i++) {
                        CharSequence cs = rnd.nextChars(10);
                        int key = writer.put(cs);
                        Assert.assertEquals(prev + 1, key);
                        Assert.assertEquals(key, writer.put(cs));
                        prev = key;
                    }

                    // try to append first batch - this should return symbol keys starting with 0
                    rnd.reset();
                    prev = -1;
                    for (int i = 0; i < N; i++) {
                        CharSequence cs = rnd.nextChars(10);
                        int key = writer.put(cs);
                        Assert.assertEquals(prev + 1, key);
                        prev = key;
                    }
                    Assert.assertEquals(SymbolTable.VALUE_IS_NULL, writer.put(null));
                }
            }
        });
    }

    @Test
    public void testCacheExhaustionFallsBackToTheOnDiskIndex() throws Exception {
        // The cache addresses its keys by 32-bit word offsets, so a column that interns
        // enough distinct symbols exhausts it and the writer drops it and looks every later
        // symbol up on disk instead. Reaching that in production takes gigabytes of
        // symbols; the limit is lowered here so the transition itself can be walked over.
        final long previousLimit = SymbolMapWriter.setCacheKeyBufferLimit(256);
        try {
            TestUtils.assertMemoryLeak(() -> {
                try (Path path = new Path().of(configuration.getDbRoot())) {
                    create(path, "x", 128, true);
                    final int symbolCount;
                    final int uncachedFrom;
                    try (
                            SymbolMapWriter writer = new SymbolMapWriter(
                                    configuration,
                                    path,
                                    "x",
                                    COLUMN_NAME_TXN_NONE,
                                    0,
                                    -1,
                                    NOOP_COLLECTOR,
                                    -1
                            )
                    ) {
                        Assert.assertTrue("the column asked for a cache", writer.isCached());
                        Assert.assertTrue("...and got one", writer.isCacheAllocated());

                        // Intern until the key buffer runs out. Every symbol is distinct, so
                        // each one takes buffer the previous ones did not.
                        final ObjList<String> cached = new ObjList<>();
                        int key = -1;
                        while (writer.isCacheAllocated() && cached.size() < 64) {
                            final String symbol = "cached-symbol-" + cached.size();
                            Assert.assertEquals(++key, writer.put(symbol));
                            cached.add(symbol);
                        }
                        Assert.assertFalse(
                                "the cache must be dropped once its key buffer is exhausted,"
                                        + " rather than grown past what it can address",
                                writer.isCacheAllocated()
                        );
                        // A concrete floor rather than "more than one". The limit above admits
                        // six of these symbols and the seventh is the one that trips the drop -
                        // the list holds all seven, since the tripping symbol is interned too,
                        // just through the fallback. A change to the cache's sizing that
                        // collapsed the cached run to a single insert would otherwise leave this
                        // case asserting the fallback over almost nothing.
                        Assert.assertTrue(
                                "the cached run was " + cached.size() + " symbols, too short to"
                                        + " exercise the cache before the drop",
                                cached.size() >= 5
                        );
                        // The column's own CACHE flag is untouched: dropping the accelerator
                        // is the writer's business, not a change to what the column declared.
                        Assert.assertTrue(writer.isCached());

                        // Existing symbols: every key interned while the cache was alive must
                        // still resolve to the same key, now off the on-disk index.
                        for (int i = 0, n = cached.size(); i < n; i++) {
                            Assert.assertEquals(
                                    "symbol " + i + " changed key after the cache was dropped",
                                    i,
                                    writer.put(cached.getQuick(i))
                            );
                        }

                        // New symbols: still appended, still sequential, still uncached.
                        final int firstUncached = cached.size();
                        for (int i = 0; i < 32; i++) {
                            Assert.assertEquals(firstUncached + i, writer.put("uncached-symbol-" + i));
                            Assert.assertFalse(writer.isCacheAllocated());
                        }

                        // Duplicates of both eras resolve to their own key rather than
                        // appending a second copy.
                        Assert.assertEquals(0, writer.put(cached.getQuick(0)));
                        Assert.assertEquals(firstUncached, writer.put("uncached-symbol-0"));
                        Assert.assertEquals(firstUncached + 31, writer.put("uncached-symbol-31"));
                        Assert.assertEquals(firstUncached + 32, writer.getSymbolCount());
                        Assert.assertEquals(SymbolTable.VALUE_IS_NULL, writer.put(null));
                        symbolCount = writer.getSymbolCount();
                        uncachedFrom = firstUncached;
                    }

                    // ...and the whole map reads back holding the values the writer was given,
                    // in the keys it handed out. Reading each value back by name is what says
                    // the fallback wrote the same thing the cache would: an identity
                    // round-trip alone cannot tell a correct map from a consistently wrong one.
                    try (SymbolMapReaderImpl reader = new SymbolMapReaderImpl(
                            configuration,
                            path,
                            "x",
                            COLUMN_NAME_TXN_NONE,
                            symbolCount
                    )) {
                        Assert.assertEquals(symbolCount, reader.getSymbolCount());
                        for (int i = 0; i < symbolCount; i++) {
                            TestUtils.assertEquals(
                                    i < uncachedFrom
                                            ? "cached-symbol-" + i
                                            : "uncached-symbol-" + (i - uncachedFrom),
                                    reader.valueOf(i)
                            );
                            Assert.assertEquals(i, reader.keyOf(reader.valueOf(i)));
                        }
                    }
                }
            });
        } finally {
            SymbolMapWriter.setCacheKeyBufferLimit(previousLimit);
        }
    }

    @Test
    public void testCloseReleasesCacheWhenCharFileReleaseFails() throws Exception {
        assertCloseReleasesCacheWhenReleaseFails(".c");
    }

    @Test
    public void testCloseReleasesCacheWhenIndexValueFileReleaseFails() throws Exception {
        assertCloseReleasesCacheWhenReleaseFails(".v");
    }

    @Test
    public void testConcurrentSymbolTableAccess() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int keys = 1000;
            final int iterations = 10000;
            final int readerCount = 3;

            CountDownLatch stopLatch = new CountDownLatch(readerCount);
            CyclicBarrier startBarrier = new CyclicBarrier(readerCount);
            AtomicInteger errors = new AtomicInteger();

            IntObjHashMap<String> symbols = new IntObjHashMap<>();

            SymbolMapReaderImpl reader;
            try (final Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", keys, false);

                // Obtain the reader when there are no symbols yet.
                reader = new SymbolMapReaderImpl(
                        configuration,
                        path,
                        "x",
                        COLUMN_NAME_TXN_NONE,
                        0
                );

                // Write the symbols.
                try (final SymbolMapWriter writer = new SymbolMapWriter(
                        configuration,
                        path,
                        "x",
                        COLUMN_NAME_TXN_NONE,
                        0,
                        -1,
                        NOOP_COLLECTOR,
                        -1,
                        false
                )) {
                    int prev = -1;
                    for (int i = 0; i < keys; i++) {
                        String symbol = "sym" + i;
                        int key = writer.put(symbol);
                        Assert.assertEquals(prev + 1, key);
                        prev = key;
                        symbols.put(key, symbol);
                    }
                }
            }

            // Reload the reader.
            reader.updateSymbolCount(keys);

            class ReaderThread extends Thread {
                final StaticSymbolTable symbolTable;

                ReaderThread(StaticSymbolTable symbolTable) {
                    this.symbolTable = symbolTable;
                }

                @Override
                public void run() {
                    Rnd rnd = new Rnd(NanosecondClockImpl.INSTANCE.getTicks(), MicrosecondClockImpl.INSTANCE.getTicks());
                    try {
                        startBarrier.await();
                        for (int i = 0; i < iterations; i++) {
                            int key = rnd.nextPositiveInt() % symbols.size();
                            int actualKey = symbolTable.keyOf(symbols.get(key));
                            Assert.assertEquals(key, actualKey);
                        }
                    } catch (Throwable e) {
                        errors.incrementAndGet();
                        e.printStackTrace();
                    } finally {
                        stopLatch.countDown();
                    }
                }
            }

            new ReaderThread(reader).start();
            for (int i = 0; i < readerCount - 1; i++) {
                new ReaderThread(reader.newSymbolTableView()).start();
            }

            try {
                Assert.assertTrue(stopLatch.await(20000, TimeUnit.SECONDS));
                Assert.assertEquals(0, errors.get());
            } finally {
                Misc.free(reader);
            }
        });
    }

    @Test
    public void testCorruptOffsetFile() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int N = 1024;
            try (Path path = new Path().of(configuration.getDbRoot()); Path path2 = new Path()) {
                create(path, "x", N, true);
                int pathSize = path.size();
                int symbolCount = 6;

                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    Assert.assertEquals(0, writer.put("A1"));
                    Assert.assertEquals(1, writer.put("A2"));
                    Assert.assertEquals(2, writer.put("A3"));
                    Assert.assertEquals(3, writer.put("A4"));
                    Assert.assertEquals(4, writer.put("A5"));
                    Assert.assertEquals(5, writer.put("A6"));
                }

                // Corrupt offset file, backup it first
                var oFile = offsetFileName(path.trimTo(pathSize), "x", -1);
                path2.of(path).put(".bak");
                FilesFacade ff = configuration.getFilesFacade();
                ff.copy(oFile, path2.$());

                try (MemoryCMARW mem = Vm.getSmallCMARWInstance(
                        configuration.getFilesFacade(),
                        offsetFileName(path.trimTo(pathSize), "x", -1),
                        MemoryTag.MMAP_DEFAULT,
                        configuration.getWriterFileOpenOpts()
                )) {
                    for (long l = SymbolMapWriter.HEADER_SIZE; l < mem.size(); l += 8) {
                        Unsafe.putLong(mem.addressOf(l), 0);
                    }
                    mem.jumpTo(mem.size());
                }

                try (
                        SymbolMapWriter ignore = new SymbolMapWriter(
                                configuration,
                                path.trimTo(pathSize),
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                symbolCount,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    Assert.fail("expected corrupt exception");
                } catch (CairoException e) {
                    Assert.assertTrue(Chars.contains(e.getMessage(), "symbol column map is corrupt"));
                }

                // restore .o file
                oFile = offsetFileName(path.trimTo(pathSize), "x", -1);
                path2.of(path).put(".bak");
                ff.remove(oFile);
                ff.copy(path2.$(), oFile);

                // Check that .c file still has the values
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path.trimTo(pathSize),
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                symbolCount,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    Assert.assertEquals(5, writer.put("A6"));
                    Assert.assertEquals(4, writer.put("A5"));
                    Assert.assertEquals(3, writer.put("A4"));
                    Assert.assertEquals(2, writer.put("A3"));
                    Assert.assertEquals(1, writer.put("A2"));
                    Assert.assertEquals(0, writer.put("A1"));
                }
            }
        });
    }

    @Test
    public void testFilterBySymbolWhileWalTableWriterHoldsUncommittedSymbols() throws Exception {
        // WAL apply adds the symbols of a transaction to the table's symbol map before it commits.
        assertFilterBySymbolWhileWriterHoldsUncommittedSymbols(true);
    }

    @Test
    public void testFilterBySymbolWhileWriterHoldsUncommittedSymbols() throws Exception {
        assertFilterBySymbolWhileWriterHoldsUncommittedSymbols(false);
    }

    @Test
    public void testHasSymbolCountAtMinimumCharSize() throws Exception {
        // A symbol takes a 4-byte length and 2 bytes per char: '' takes 4 bytes, every other symbol at least 6. The
        // chars of '' alone end at 4, and those of '', 'a' and 'b' at 16, the least that 1 and 3 symbols take.
        TestUtils.assertMemoryLeak(() -> {
            final FilesFacade ff = configuration.getFilesFacade();
            final long tempMem8b = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "e", 64, true);
                try (SymbolMapWriter writer = openWriter(path, "e")) {
                    Assert.assertEquals(0, writer.put(""));
                }
                Assert.assertEquals(4, readOffsetFileLong(path, "e", keyToOffset(1), tempMem8b));
                Assert.assertTrue(hasSymbolCount(ff, path, "e", COLUMN_NAME_TXN_NONE, 1, tempMem8b));

                create(path, "x", 64, true);
                try (SymbolMapWriter writer = openWriter(path, "x")) {
                    Assert.assertEquals(0, writer.put(""));
                    Assert.assertEquals(1, writer.put("a"));
                    Assert.assertEquals(2, writer.put("b"));
                }
                Assert.assertEquals(16, readOffsetFileLong(path, "x", keyToOffset(3), tempMem8b));
                Assert.assertTrue(hasSymbolCount(ff, path, "x", COLUMN_NAME_TXN_NONE, 3, tempMem8b));

                // a byte less than 3 symbols take
                writeOffsetFileLong(path, "x", keyToOffset(3), 15, tempMem8b);
                Assert.assertFalse(hasSymbolCount(ff, path, "x", COLUMN_NAME_TXN_NONE, 3, tempMem8b));
            } finally {
                Unsafe.free(tempMem8b, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testHasSymbolCountFailsOnUnreadableMap() throws Exception {
        // An offset file that cannot be opened, sized or read tells nothing about the map: the check throws rather than
        // answer, closes what it opened, and leaves the path as it found it.
        TestUtils.assertMemoryLeak(() -> {
            final UnreadableOffsetFileFacade ff = new UnreadableOffsetFileFacade();
            final long tempMem8b = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try (Path path = new Path().of(configuration.getDbRoot()); Path offsetFile = new Path()) {
                final int pathSize = path.size();
                try {
                    hasSymbolCount(ff, path, "missing", COLUMN_NAME_TXN_NONE, 0, tempMem8b);
                    Assert.fail("the offset file does not exist");
                } catch (CairoException e) {
                    offsetFileName(offsetFile.of(path), "missing", COLUMN_NAME_TXN_NONE);
                    TestUtils.assertContains(
                            e.getFlyweightMessage(),
                            "could not open, file does not exist: " + offsetFile + ']'
                    );
                }
                Assert.assertEquals(pathSize, path.size());

                create(path, "x", 64, true);
                try (SymbolMapWriter writer = openWriter(path, "x")) {
                    Assert.assertEquals(0, writer.put("a"));
                }
                ff.isLengthFailing = true;
                try {
                    hasSymbolCount(ff, path, "x", COLUMN_NAME_TXN_NONE, 1, tempMem8b);
                    Assert.fail("the offset file cannot be sized");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "Checking file size failed");
                }
                Assert.assertFalse("the failure was not injected", ff.isLengthFailing);
                Assert.assertEquals(pathSize, path.size());

                ff.isReadFailing = true;
                try {
                    hasSymbolCount(ff, path, "x", COLUMN_NAME_TXN_NONE, 1, tempMem8b);
                    Assert.fail("the offset file cannot be read");
                } catch (CairoException e) {
                    offsetFileName(offsetFile.of(path), "x", COLUMN_NAME_TXN_NONE);
                    TestUtils.assertContains(
                            e.getFlyweightMessage(),
                            "could not read long [path=" + offsetFile + ", fd="
                    );
                }
                Assert.assertFalse("the failure was not injected", ff.isReadFailing);
                Assert.assertEquals(pathSize, path.size());

                // the map holds its symbol, now that the file reads
                Assert.assertTrue(hasSymbolCount(ff, path, "x", COLUMN_NAME_TXN_NONE, 1, tempMem8b));
                Assert.assertEquals(pathSize, path.size());
            } finally {
                Unsafe.free(tempMem8b, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testHasSymbolCountOfEmptiedMap() throws Exception {
        // An emptied map holds no symbols: zeros follow the header of its offset file while its writer stays open, as
        // in a process killed after it emptied the map, and after the writer closed. Past the first page, the offset
        // file ends before the offset a count names.
        TestUtils.assertMemoryLeak(() -> {
            final FilesFacade ff = configuration.getFilesFacade();
            final long tempMem8b = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", 64, true);
                try (SymbolMapWriter writer = openWriter(path, "x")) {
                    for (int i = 0; i < 6; i++) {
                        Assert.assertEquals(i, writer.put("A" + (i + 1)));
                    }
                    Assert.assertTrue(hasSymbolCount(ff, path, "x", COLUMN_NAME_TXN_NONE, 6, tempMem8b));
                    writer.truncate();
                    Assert.assertFalse(hasSymbolCount(ff, path, "x", COLUMN_NAME_TXN_NONE, 6, tempMem8b));
                    Assert.assertTrue(hasSymbolCount(ff, path, "x", COLUMN_NAME_TXN_NONE, 0, tempMem8b));
                }
                Assert.assertFalse(hasSymbolCount(ff, path, "x", COLUMN_NAME_TXN_NONE, 6, tempMem8b));
                Assert.assertTrue(hasSymbolCount(ff, path, "x", COLUMN_NAME_TXN_NONE, 0, tempMem8b));

                final int symbolCount = 10_000;
                create(path, "y", 1024, true);
                try (SymbolMapWriter writer = openWriter(path, "y")) {
                    for (int i = 0; i < symbolCount; i++) {
                        Assert.assertEquals(i, writer.put("symbol" + i));
                    }
                    Assert.assertTrue(hasSymbolCount(ff, path, "y", COLUMN_NAME_TXN_NONE, symbolCount, tempMem8b));
                    writer.truncate();
                    // Windows does not cut a file below the length a view of it was mapped at while the writer
                    // keeps a view: there the writer zeroes the tail, and cuts the file when it closes
                    if (!Os.isWindows()) {
                        Assert.assertTrue(offsetFileLength(path, "y") < keyToOffset(symbolCount) + Long.BYTES);
                    }
                    Assert.assertFalse(hasSymbolCount(ff, path, "y", COLUMN_NAME_TXN_NONE, symbolCount, tempMem8b));
                }
                Assert.assertTrue(offsetFileLength(path, "y") < keyToOffset(symbolCount) + Long.BYTES);
                Assert.assertFalse(hasSymbolCount(ff, path, "y", COLUMN_NAME_TXN_NONE, symbolCount, tempMem8b));
                Assert.assertTrue(hasSymbolCount(ff, path, "y", COLUMN_NAME_TXN_NONE, 0, tempMem8b));
            } finally {
                Unsafe.free(tempMem8b, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testHasSymbolCountOfMapThatHoldsIt() throws Exception {
        // A map holds the symbols its writer wrote, whether the writer stays open, as in a process killed with it, or
        // closed, but not one symbol more: the offset file holds zeros past the end offset of the last symbol.
        TestUtils.assertMemoryLeak(() -> {
            final FilesFacade ff = configuration.getFilesFacade();
            final long tempMem8b = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int pathSize = path.size();
                create(path, "x", 64, true);
                try (SymbolMapWriter writer = openWriter(path, "x")) {
                    for (int i = 0; i < 6; i++) {
                        Assert.assertEquals(i, writer.put("A" + (i + 1)));
                    }
                    Assert.assertTrue(hasSymbolCount(ff, path, "x", COLUMN_NAME_TXN_NONE, 6, tempMem8b));
                    Assert.assertFalse(hasSymbolCount(ff, path, "x", COLUMN_NAME_TXN_NONE, 7, tempMem8b));
                }
                Assert.assertTrue(hasSymbolCount(ff, path, "x", COLUMN_NAME_TXN_NONE, 6, tempMem8b));
                Assert.assertFalse(hasSymbolCount(ff, path, "x", COLUMN_NAME_TXN_NONE, 7, tempMem8b));
                Assert.assertTrue(hasSymbolCount(ff, path, "x", COLUMN_NAME_TXN_NONE, 0, tempMem8b));
                Assert.assertEquals(pathSize, path.size());
            } finally {
                Unsafe.free(tempMem8b, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testKeyOfCachedKeyLeavesReaderCacheEmpty() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int n = 5000;
                create(path, "x", n, true);
                try (SymbolMapWriter writer = new SymbolMapWriter(
                        configuration,
                        path,
                        "x",
                        COLUMN_NAME_TXN_NONE,
                        0,
                        -1,
                        NOOP_COLLECTOR,
                        -1
                )) {
                    for (int i = 0; i < n; i++) {
                        writer.put("key" + i);
                    }
                }

                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(new NativeMemoryBudget(1024 * 1024));
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, n, pool, 0)
                ) {
                    Assert.assertTrue(reader.isCached());
                    Assert.assertEquals(n - 1, reader.keyOf("key" + (n - 1), n - 1));
                    Assert.assertEquals(4500, reader.keyOf("key4500", n - 1));
                    Assert.assertEquals(4097, reader.keyOf("key4097", SymbolTable.VALUE_NOT_FOUND));
                    Assert.assertEquals(4099, reader.keyOf("key4099", n));
                    Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, reader.keyOf("missing", 4096));
                    Assert.assertEquals(SymbolTable.VALUE_IS_NULL, reader.keyOf(null, 4096));
                    Assert.assertEquals(0, reader.getCacheSize());
                    final CharSequence value = reader.valueOf(4500);
                    Assert.assertEquals(SymbolMapSegments.SEGMENT_KEYS, reader.getCacheSize());
                    // a wrong hint must not rebind the valueOf() view passed in as the value
                    Assert.assertEquals(4500, reader.keyOf(value, 4501));
                    TestUtils.assertEquals("key4500", value);
                    Assert.assertEquals(SymbolMapSegments.SEGMENT_KEYS, reader.getCacheSize());
                }
            }
        });
    }

    @Test
    public void testKeyOfCachedKeyThroughLiveViewOverlayLeavesReaderCacheEmpty() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int n = 5000;
                create(path, "x", n, true);
                try (SymbolMapWriter writer = new SymbolMapWriter(
                        configuration,
                        path,
                        "x",
                        COLUMN_NAME_TXN_NONE,
                        0,
                        -1,
                        NOOP_COLLECTOR,
                        -1
                )) {
                    for (int i = 0; i < n; i++) {
                        writer.put("key" + i);
                    }
                }

                final IntList columnTypes = new IntList();
                columnTypes.add(ColumnType.SYMBOL);
                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(new NativeMemoryBudget(1024 * 1024));
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, n, pool, 0);
                        LiveViewSymbolCache cache = new LiveViewSymbolCache(columnTypes);
                        LiveViewSymbolTable overlay = new LiveViewSymbolTable().of(reader, cache, 0, 0, false, false)
                ) {
                    Assert.assertTrue(reader.isCached());
                    Assert.assertEquals(n - 1, overlay.keyOf("key" + (n - 1), n - 1));
                    Assert.assertEquals(4500, overlay.keyOf("key4500", n - 1));
                    Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, overlay.keyOf("missing", n));
                    Assert.assertEquals(SymbolTable.VALUE_IS_NULL, overlay.keyOf(null, 3));
                    Assert.assertEquals(0, reader.getCacheSize());
                }
            }
        });
    }

    @Test
    public void testKeyOfFindsVisibleSymbolsWhileWriterExtendsIndex() throws Exception {
        // The reader maps the index value file when it opens. The symbols the writer adds after
        // that start new value blocks past the mapping, while the bucket value counts, which the
        // writer updates in place, already count them. A lookup of a bucket's newest visible symbol
        // used to fail when that symbol filled the last mapped block of its bucket.
        TestUtils.assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                // 64 hash buckets for 1_000 symbols, so most buckets span several value blocks.
                final int capacity = 128;
                final int n = 1_000;
                create(path, "x", capacity, false);
                try (SymbolMapWriter writer = new SymbolMapWriter(
                        configuration,
                        path,
                        "x",
                        COLUMN_NAME_TXN_NONE,
                        0,
                        -1,
                        NOOP_COLLECTOR,
                        -1
                )) {
                    for (int i = 0; i < n; i++) {
                        Assert.assertEquals(i, writer.put("sym" + i));
                    }

                    try (SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, n)) {
                        for (int i = 0; i < n; i++) {
                            Assert.assertEquals("sym" + i, i, reader.keyOf("sym" + i));
                        }

                        for (int i = n; i < 2 * n; i++) {
                            Assert.assertEquals(i, writer.put("sym" + i));
                        }

                        for (int i = 0; i < n; i++) {
                            Assert.assertEquals("sym" + i, i, reader.keyOf("sym" + i));
                        }
                        // The reader's symbol count bounds the lookup, so it doesn't see the new symbols.
                        for (int i = n; i < 2 * n; i++) {
                            Assert.assertEquals("sym" + i, SymbolTable.VALUE_NOT_FOUND, reader.keyOf("sym" + i));
                        }

                        reader.updateSymbolCount(2 * n);
                        for (int i = 0; i < 2 * n; i++) {
                            Assert.assertEquals("sym" + i, i, reader.keyOf("sym" + i));
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testKeyOfPastIndexKeyCountAllocatesNothing() throws Exception {
        // A value whose bounded hash falls at or past the index's key count gets the shared empty
        // row cursor. Neither the reader's pooled cursor nor a view's reused one may be lost to it,
        // or the next in-range lookup allocates a replacement cursor.
        TestUtils.assertMemoryLeak(() -> {
            final int symbolCapacity = 1024;
            // SymbolMapReaderImpl bounds value hashes with this mask
            final int maxHash = Numbers.ceilPow2(symbolCapacity / 2) - 1;
            // The only stored value hashes to bucket 0, so the index's key count is 1 and every
            // other bucket lies past it.
            String stored = null;
            for (int i = 0; stored == null; i++) {
                final String candidate = "stored" + i;
                if (Hash.boundedHash(candidate, maxHash) == 0) {
                    stored = candidate;
                }
            }
            String missing = null;
            for (int i = 0; missing == null; i++) {
                final String candidate = "missing" + i;
                if (Hash.boundedHash(candidate, maxHash) > 0) {
                    missing = candidate;
                }
            }

            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", symbolCapacity, false);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1
                        )
                ) {
                    Assert.assertEquals(0, writer.put(stored));
                }
                try (
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 1);
                        TestUtils.ThreadMetricsScope<ThreadMXBean> scope = TestUtils.threadAllocationScope()
                ) {
                    final StaticSymbolTable view = reader.newSymbolTableView();
                    // the first round fills the reader's cursor pool and the view's cursor
                    assertAlternatingLookups(reader, view, stored, missing, 100);

                    final ThreadMXBean threadMXBean = scope.getBean();
                    final long threadId = Thread.currentThread().threadId();
                    final long before = threadMXBean.getThreadAllocatedBytes(threadId);
                    assertAlternatingLookups(reader, view, stored, missing, 10_000);
                    final long allocated = threadMXBean.getThreadAllocatedBytes(threadId) - before;
                    Assert.assertTrue(
                            "10,000 rounds of lookups allocated " + allocated + " bytes",
                            allocated < 64 * 1024
                    );
                }
            }
        });
    }

    @Test
    public void testLookupPerformance() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int N = 10000000;
            int symbolCount = 1024;
            ObjList<String> symbols = new ObjList<>();
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", symbolCount, true);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    Rnd rnd = new Rnd();
                    int prev = -1;
                    for (int i = 0; i < symbolCount; i++) {
                        CharSequence cs = rnd.nextChars(10);
                        int key = writer.put(cs);
                        symbols.add(cs.toString());
                        Assert.assertEquals(prev + 1, key);
                        prev = key;
                    }

                    long t = System.nanoTime();
                    for (int i = 0; i < N; i++) {
                        int key = rnd.nextPositiveInt() % symbolCount;
                        Assert.assertEquals(key, writer.put(symbols.getQuick(key)));
                    }
                    System.out.println("SymbolMapWriter lookup performance [10M <500ms]: " + (System.nanoTime() - t) / 1000000);
                }
            }
        });
    }

    @Test
    public void testMapDoesNotExist() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                try {
                    new SymbolMapWriter(
                            configuration,
                            path,
                            "x",
                            COLUMN_NAME_TXN_NONE,
                            0,
                            -1,
                            NOOP_COLLECTOR,
                            -1,
                            false
                    );
                    Assert.fail();
                } catch (CairoException e) {
                    Assert.assertTrue(Chars.contains(e.getMessage(), "does not exist"));
                }
            }
        });
    }

    @Test
    public void testMergeAppend() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int N = 10;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", N, true);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    int prev = -1;
                    for (int i = 0; i < N; i++) {
                        CharSequence cs = String.valueOf(i);
                        int key = writer.put(cs);
                        Assert.assertEquals(prev + 1, key);
                        Assert.assertEquals(key, writer.put(cs));
                        prev = key;
                    }
                }

                create(path, "y", N, true);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "y",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    int prev = -1;
                    for (int i = N; i < 2 * N; i++) {
                        CharSequence cs = String.valueOf(i);
                        int key = writer.put(cs);
                        Assert.assertEquals(prev + 1, key);
                        Assert.assertEquals(key, writer.put(cs));
                        prev = key;
                    }
                }

                create(path, "z", 2 * N, true);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "z",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    try (SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, N)) {
                        boolean remapped = SymbolMapWriter.mergeSymbols(writer, reader);
                        Assert.assertFalse(remapped);
                    }

                    try (SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "y", COLUMN_NAME_TXN_NONE, N)) {
                        boolean remapped = SymbolMapWriter.mergeSymbols(writer, reader);
                        Assert.assertTrue(remapped);
                    }
                }

                try (SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "z", COLUMN_NAME_TXN_NONE, 2 * N)) {

                    for (int i = 0; i < 2 * N; i++) {
                        CharSequence cs = String.valueOf(i);
                        TestUtils.assertEquals(cs, reader.valueOf(i));
                        Assert.assertEquals(i, reader.keyOf(cs));
                    }

                    Assert.assertEquals(2 * N, reader.getSymbolCount());
                    Assert.assertNull(reader.valueOf(-1));
                    Assert.assertNull(reader.valueOf(2 * N));
                    Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, reader.keyOf("hola"));
                }
            }
        });
    }

    @Test
    public void testMergeIntoEmpty() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int N = 10000;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", N, false);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    int prev = -1;
                    for (int i = 0; i < N; i++) {
                        CharSequence cs = String.valueOf(i);
                        int key = writer.put(cs);
                        Assert.assertEquals(prev + 1, key);
                        prev = key;
                    }

                }

                create(path, "y", N, true);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "y",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    try (SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, N)) {
                        boolean remapped = SymbolMapWriter.mergeSymbols(writer, reader);
                        Assert.assertFalse(remapped);

                        for (int i = 0; i < N; i++) {
                            CharSequence cs = String.valueOf(i);
                            TestUtils.assertEquals(cs, reader.valueOf(i));
                            Assert.assertEquals(i, reader.keyOf(cs));
                        }

                        Assert.assertEquals(N, reader.getSymbolCount());
                        Assert.assertNull(reader.valueOf(-1));
                        Assert.assertNull(reader.valueOf(N));
                        Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, reader.keyOf("hola"));
                    }
                }
            }
        });
    }

    @Test
    public void testMergeOverlapped() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int N = 10;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                int plen = path.size();
                create(path, "x", N, true);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    int prev = -1;
                    for (int i = 0; i < N; i++) {
                        CharSequence cs = String.valueOf(i);
                        int key = writer.put(cs);
                        Assert.assertEquals(prev + 1, key);
                        Assert.assertEquals(key, writer.put(cs));
                        prev = key;
                    }
                }

                create(path, "y", N, true);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "y",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    int prev = -1;
                    for (int i = 0; i < N; i++) {
                        CharSequence cs = String.valueOf(i + N / 2);
                        int key = writer.put(cs);
                        Assert.assertEquals(prev + 1, key);
                        Assert.assertEquals(key, writer.put(cs));
                        prev = key;
                    }
                }

                int T = N + N / 2;
                create(path, "z", T, true);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "z",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    try (SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, N)) {
                        try (
                                MemoryCMARW mem = Vm.getSmallCMARWInstance(
                                        configuration.getFilesFacade(),
                                        path.concat("x").put(TableUtils.SYMBOL_KEY_REMAP_FILE_SUFFIX).$(),
                                        MemoryTag.MMAP_DEFAULT,
                                        configuration.getWriterFileOpenOpts()
                                )
                        ) {
                            SymbolMapWriter.mergeSymbols(writer, reader, mem);
                            for (int i = 0; i < N; i++) {
                                long newId = mem.getInt(i * Integer.BYTES);
                                Assert.assertEquals(i, newId);
                            }
                        }
                    }

                    path.trimTo(plen);
                    try (SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "y", COLUMN_NAME_TXN_NONE, N)) {
                        try (
                                MemoryCMARW mem = Vm.getSmallCMARWInstance(
                                        configuration.getFilesFacade(),
                                        path.concat("y").put(TableUtils.SYMBOL_KEY_REMAP_FILE_SUFFIX).$(),
                                        MemoryTag.MMAP_DEFAULT,
                                        configuration.getWriterFileOpenOpts()
                                )
                        ) {
                            SymbolMapWriter.mergeSymbols(writer, reader, mem);
                            for (int i = 0; i < N; i++) {
                                long newId = mem.getInt(i * Integer.BYTES);
                                Assert.assertEquals(i + N / 2, newId);
                            }
                        }
                    }
                }

                path.trimTo(plen);
                try (SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "z", COLUMN_NAME_TXN_NONE, T)) {

                    for (int i = 0; i < T; i++) {
                        CharSequence cs = String.valueOf(i);
                        TestUtils.assertEquals(cs, reader.valueOf(i));
                        Assert.assertEquals(i, reader.keyOf(cs));
                    }

                    Assert.assertEquals(T, reader.getSymbolCount());
                    Assert.assertNull(reader.valueOf(-1));
                    Assert.assertNull(reader.valueOf(T));
                    Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, reader.keyOf("hola"));
                }
            }
        });
    }

    @Test
    public void testMergeWithEmpty() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int N = 10000;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", N, false);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    int prev = -1;
                    for (int i = 0; i < N; i++) {
                        CharSequence cs = String.valueOf(i);
                        int key = writer.put(cs);
                        Assert.assertEquals(prev + 1, key);
                        prev = key;
                    }
                    create(path, "y", N, true);
                    try (SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "y", COLUMN_NAME_TXN_NONE, 0)) {
                        boolean remapped = SymbolMapWriter.mergeSymbols(writer, reader);
                        Assert.assertFalse(remapped);
                    }
                }

                try (SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, N)) {
                    for (int i = 0; i < N; i++) {
                        CharSequence cs = String.valueOf(i);
                        TestUtils.assertEquals(cs, reader.valueOf(i));
                        Assert.assertEquals(i, reader.keyOf(cs));
                    }

                    Assert.assertEquals(N, reader.getSymbolCount());
                    Assert.assertNull(reader.valueOf(-1));
                    Assert.assertNull(reader.valueOf(N));
                    Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, reader.keyOf("hola"));
                }
            }
        });
    }

    @Test
    public void testReadEmptySymbolMap() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int N = 10000;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", N, true);
                try (SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 0)) {
                    Assert.assertEquals(N, reader.getSymbolCapacity());
                    Assert.assertNull(reader.valueOf(-1));
                    Assert.assertEquals(SymbolTable.VALUE_IS_NULL, reader.keyOf(null));
                }
            }
        });
    }

    @Test
    public void testReaderCache() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", 16, true);

                int[] keys = new int[16];
                try (SymbolMapWriter writer = new SymbolMapWriter(
                        configuration,
                        path,
                        "x",
                        COLUMN_NAME_TXN_NONE,
                        0,
                        -1,
                        NOOP_COLLECTOR,
                        -1,
                        false
                )) {
                    for (int i = 0; i < keys.length; i++) {
                        keys[i] = writer.put("key" + i);
                    }
                }

                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(new NativeMemoryBudget(1024 * 1024));
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, keys.length, pool, 0)
                ) {
                    Assert.assertTrue(reader.isCached());
                    Assert.assertEquals(0, reader.getCacheSize());
                    for (int i = 0; i < keys.length; i++) {
                        TestUtils.assertEquals("key" + i, reader.valueOf(keys[i]));
                        Assert.assertEquals(keys.length, reader.getCacheSize());
                    }
                    for (int i = 0; i < keys.length; i++) {
                        final int j = keys.length - 1 - i;
                        final CharSequence a = reader.valueOf(keys[i]);
                        final CharSequence b = reader.valueBOf(keys[j]);
                        TestUtils.assertEquals("key" + i, a);
                        TestUtils.assertEquals("key" + j, b);
                    }
                    Assert.assertEquals(keys.length, reader.getCacheSize());
                }
            }
        });
    }

    @Test
    public void testReaderSnapshotFindsCommittedSymbolsAfterLaterCommit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL CAPACITY 128) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(insertAccounts(1, 40));
            drainWalQueue();
            try (TableReader reader = getReader("t")) {
                final SymbolMapReader symbols = reader.getSymbolMapReader(1);
                Assert.assertEquals(40, symbols.getSymbolCount());
                for (int i = 1; i <= 40; i++) {
                    Assert.assertEquals("acct-" + i, i - 1, symbols.keyOf("acct-" + i));
                }

                // A later commit adds symbols. The reader stays on its snapshot.
                execute(insertAccounts(41, 200));
                drainWalQueue();
                Assert.assertEquals(40, symbols.getSymbolCount());
                for (int i = 1; i <= 40; i++) {
                    Assert.assertEquals("acct-" + i, i - 1, symbols.keyOf("acct-" + i));
                }
                Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, symbols.keyOf("acct-41"));
            }
        });
    }

    @Test
    public void testReaderWhenMapDoesNotExist() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                try {
                    new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 0);
                    Assert.fail();
                } catch (CairoException e) {
                    Assert.assertTrue(Chars.contains(e.getMessage(), "does not exist"));
                }
            }
        });
    }

    @Test
    public void testReaderWithShortHeader() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                int plen = path.size();
                Assert.assertTrue(configuration.getFilesFacade().touch(path.concat("x").put(".o").$()));
                try {
                    new SymbolMapReaderImpl(configuration, path.trimTo(plen), "x", COLUMN_NAME_TXN_NONE, 0);
                    Assert.fail();
                } catch (CairoException e) {
                    Assert.assertTrue(Chars.contains(e.getMessage(), "too short"));
                }
            }
        });
    }

    @Test
    public void testReopenWritesNoSkippedKeys() throws Exception {
        // A writer that opens a symbol map opens the index of the map, which writes nothing to its key file, and the
        // symbols it adds after that find zeros in the index entries they make keys.
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                // 8_192 hash buckets: the new symbols land in buckets that hold symbols and in buckets that hold none
                create(path, "x", 16_384, false);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1
                        )
                ) {
                    for (int i = 0; i < 5_000; i++) {
                        Assert.assertEquals(i, writer.put("symbol" + i));
                    }
                }

                BitmapIndexWriter.testZeroedKeyBytes.set(0);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                5_000,
                                -1,
                                NOOP_COLLECTOR,
                                -1
                        )
                ) {
                    Assert.assertEquals(0, BitmapIndexWriter.testZeroedKeyBytes.get());
                    // the old symbols through the index, then 1_000 new ones
                    for (int i = 0; i < 6_000; i++) {
                        Assert.assertEquals(i, writer.put("symbol" + i));
                    }
                    Assert.assertEquals(6_000, writer.getSymbolCount());
                }
                Assert.assertEquals(0, BitmapIndexWriter.testZeroedKeyBytes.get());

                try (SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 6_000)) {
                    for (int i = 0; i < 6_000; i++) {
                        Assert.assertEquals(i, reader.keyOf("symbol" + i));
                        TestUtils.assertEquals("symbol" + i, reader.valueOf(i));
                    }
                    Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, reader.keyOf("symbol6000"));
                }
            }
        });
    }

    @Test
    public void testRollback() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int N = 1024;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", N, true);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    Rnd rnd = new Rnd();
                    int prev = -1;
                    for (int i = 0; i < N; i++) {
                        CharSequence cs = rnd.nextChars(10);
                        int key = writer.put(cs);
                        Assert.assertEquals(prev + 1, key);
                        Assert.assertEquals(key, writer.put(cs));
                        prev = key;
                    }

                    writer.rollback(N / 2);

                    prev = N / 2 - 1;
                    for (int i = 0; i < N; i++) {
                        CharSequence cs = rnd.nextChars(10);
                        int key = writer.put(cs);
                        Assert.assertEquals(prev + 1, key);
                        Assert.assertEquals(key, writer.put(cs));
                        prev = key;
                    }
                }
            }
        });
    }

    @Test
    public void testRollbackAndRetry() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int N = 1024;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", N, true);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    Assert.assertEquals(0, writer.put("A1"));
                    Assert.assertEquals(1, writer.put("A2"));
                    Assert.assertEquals(2, writer.put("A3"));
                    Assert.assertEquals(3, writer.put("A4"));
                    Assert.assertEquals(4, writer.put("A5"));

                    Assert.assertEquals(5, writer.put("A6"));
                    Assert.assertEquals(6, writer.put("A7"));
                    Assert.assertEquals(7, writer.put("A8"));
                    Assert.assertEquals(8, writer.put("A9"));
                    Assert.assertEquals(9, writer.put("A10"));

                    writer.rollback(5);

                    Assert.assertEquals(5, writer.put("A6"));
                    Assert.assertEquals(6, writer.put("A7"));
                    Assert.assertEquals(7, writer.put("A8"));
                    Assert.assertEquals(8, writer.put("A9"));
                    Assert.assertEquals(9, writer.put("A10"));

                }
            }
        });
    }

    @Test
    public void testRollbackFuzz() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        int symbols = 64 + rnd.nextInt(1024);

        int resets = 10 + rnd.nextInt(10);

        // Create longer symbols to hit various mapping page sizes
        int symbolPrefixSize = (rnd.nextInt(200) + 5) / 3;
        StringBuilder symbolPrefix = new StringBuilder("abc");
        symbolPrefix.repeat("abc", Math.max(0, symbolPrefixSize));
        String prefix = symbolPrefix.toString();

        TestUtils.assertMemoryLeak(() -> {
            int N = 128;
            ObjList<CharSequence> symbolList = new ObjList<>();
            IntList indexList = new IntList();

            try (Path path = new Path().of(configuration.getDbRoot())) {

                SymbolMapUtil smu = new SymbolMapUtil();
                create(path, "x", N, true);

                SymbolMapWriter w = new SymbolMapWriter(
                        configuration,
                        path,
                        "x",
                        COLUMN_NAME_TXN_NONE,
                        0,
                        -1,
                        NOOP_COLLECTOR,
                        -1,
                        false
                );
                int hi = rnd.nextInt(symbols);
                hi = addRange(w, 0, hi, rnd, symbolList, indexList, prefix);

                for (int i = 0; i < resets; i++) {
                    int resetTo = Math.max(0, rnd.nextInt(Math.max(1, hi - 100)));
                    w.close();

                    destroySymbolFilesOffsets(path, "x", resetTo, rnd);
                    smu.rebuildSymbolFiles(configuration, path, "x", -1, resetTo, -1);

                    w = new SymbolMapWriter(
                            configuration,
                            path,
                            "x",
                            COLUMN_NAME_TXN_NONE,
                            resetTo,
                            -1,
                            NOOP_COLLECTOR,
                            -1,
                            false
                    );

                    hi = resetTo + rnd.nextInt(symbols - resetTo);
                    hi = addRange(w, resetTo, Math.max(resetTo, hi), rnd, symbolList, indexList, prefix);
                }
                w.close();
            }
        });
    }

    @Test
    public void testRollbackKeepsKeysOfRetainedSymbols() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // small capacity, so that the retained symbols share index buckets with the new ones
            int capacity = 16;
            int N = 1024;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", capacity, true);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1
                        )
                ) {
                    for (int i = 0; i < N; i++) {
                        Assert.assertEquals(i, writer.put("sym" + i));
                    }

                    writer.rollback(N / 2);

                    // the cache is empty now, but the symbols below N / 2 are still in the map
                    for (int i = 0; i < N / 2; i++) {
                        Assert.assertEquals(i, writer.put("sym" + i));
                    }
                    for (int i = N / 2; i < N; i++) {
                        Assert.assertEquals(i, writer.put("new" + i));
                    }
                    for (int i = N / 2; i < N; i++) {
                        Assert.assertEquals(i, writer.put("new" + i));
                    }
                    Assert.assertEquals(N, writer.getSymbolCount());
                }
            }
        });
    }

    @Test
    public void testShortHeader() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                int plen = path.size();
                Assert.assertTrue(configuration.getFilesFacade().touch(path.concat("x").put(".o").$()));
                try {
                    new SymbolMapWriter(
                            configuration,
                            path.trimTo(plen),
                            "x",
                            COLUMN_NAME_TXN_NONE,
                            0,
                            -1,
                            NOOP_COLLECTOR,
                            -1,
                            false
                    );
                    Assert.fail();
                } catch (CairoException e) {
                    Assert.assertTrue(Chars.contains(e.getMessage(), "too short"));
                }
            }
        });
    }

    @Test
    public void testSortedKeysFollowTheSymbols() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", 1024, true);
                try (SymbolMapWriter writer = new SymbolMapWriter(configuration, path, "x", COLUMN_NAME_TXN_NONE, 0, -1, NOOP_COLLECTOR, -1)) {
                    writer.put("c");
                    writer.put("a");
                    writer.put("b");
                    SymbolMapReaderImpl.isKeySortCounterEnabled = true;
                    try (SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 3)) {
                        SymbolMapReaderImpl.testKeySorts.set(0);
                        assertSortedKeys(reader, 1, 2, 0);
                        assertSortedKeys(reader, 1, 2, 0);
                        Assert.assertEquals(1, SymbolMapReaderImpl.testKeySorts.get());

                        // an appended symbol merges into the order
                        writer.put("aa");
                        reader.updateSymbolCount(4);
                        assertSortedKeys(reader, 1, 3, 2, 0);
                        Assert.assertEquals(2, SymbolMapReaderImpl.testKeySorts.get());

                        // a key past a shrunk symbol count may come back with another value
                        writer.rollback(3);
                        reader.updateSymbolCount(3);
                        assertSortedKeys(reader, 1, 2, 0);
                        writer.put("0");
                        reader.updateSymbolCount(4);
                        assertSortedKeys(reader, 3, 1, 2, 0);
                        Assert.assertEquals(4, SymbolMapReaderImpl.testKeySorts.get());

                        // a reopen of the symbol map sorts its symbols anew
                        reader.of(configuration, path, "x", COLUMN_NAME_TXN_NONE, 4);
                        assertSortedKeys(reader, 3, 1, 2, 0);
                        Assert.assertEquals(5, SymbolMapReaderImpl.testKeySorts.get());

                        // runs past the insertion sort, and appended runs that merge into them, sort as String does
                        final Rnd rnd = new Rnd();
                        final ObjList<String> values = new ObjList<>();
                        for (int i = 0; i < 4; i++) {
                            values.add(Chars.toString(reader.valueOf(i)));
                        }
                        for (int batch = 0; batch < 3; batch++) {
                            final int sortedCount = values.size();
                            for (int i = 0; i < 200; i++) {
                                final String value = Chars.toString(rnd.nextChars(1 + rnd.nextInt(6)));
                                if (writer.put(value) == values.size()) {
                                    values.add(value);
                                }
                            }
                            reader.updateSymbolCount(values.size());
                            final Integer[] expected = new Integer[values.size()];
                            for (int i = 0; i < expected.length; i++) {
                                expected[i] = i;
                            }
                            Arrays.sort(expected, (l, r) -> values.getQuick(l).compareTo(values.getQuick(r)));
                            final int[] expectedKeys = new int[expected.length];
                            for (int i = 0; i < expected.length; i++) {
                                expectedKeys[i] = expected[i];
                            }
                            // the reader keeps the sorted keys alone once the sort ends, not the runs it merged
                            final long readerBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_READER);
                            assertSortedKeys(reader, expectedKeys);
                            Assert.assertEquals((long) (values.size() - sortedCount) * Integer.BYTES, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_READER) - readerBytes);
                        }
                        Assert.assertEquals(8, SymbolMapReaderImpl.testKeySorts.get());
                    } finally {
                        SymbolMapReaderImpl.isKeySortCounterEnabled = false;
                    }
                }
            }
        });
    }

    @Test
    public void testSimpleAdd() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int N = 1000000;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", N, false);
                try (SymbolMapWriter writer = new SymbolMapWriter(
                        configuration,
                        path,
                        "x",
                        COLUMN_NAME_TXN_NONE,
                        0,
                        -1,
                        NOOP_COLLECTOR,
                        -1,
                        false
                )
                ) {
                    Rnd rnd = new Rnd();
                    int prev = -1;
                    for (int i = 0; i < N; i++) {
                        CharSequence cs = rnd.nextChars(10);
                        int key = writer.put(cs);
                        Assert.assertEquals(prev + 1, key);
                        Assert.assertEquals(key, writer.put(cs));
                        prev = key;
                    }
                }
            }
        });
    }

    @Test
    public void testSimpleRead() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int N = 1000000;
            Rnd rnd = new Rnd();
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", N, false);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    int prev = -1;
                    for (int i = 0; i < N; i++) {
                        CharSequence cs = rnd.nextChars(10);
                        int key = writer.put(cs);
                        Assert.assertEquals(prev + 1, key);
                        prev = key;
                    }
                }
                rnd.reset();
                try (SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, N)) {
                    for (int i = 0; i < N; i++) {
                        CharSequence cs = rnd.nextChars(10);
                        TestUtils.assertEquals(cs, reader.valueOf(i));
                        Assert.assertEquals(i, reader.keyOf(cs));
                    }

                    Assert.assertEquals(N, reader.getSymbolCount());
                    Assert.assertNull(reader.valueOf(-1));
                    Assert.assertNull(reader.valueOf(N));
                    Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, reader.keyOf("hola"));
                }
            }
        });
    }

    @Test
    public void testStaticSymbolKeysFollowSymbolCount() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                createMap(path, "x", "v", 5, -1, 0);
                try (SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 2)) {
                    CharSequenceHashSet values = new CharSequenceHashSet();
                    values.add("v1");
                    values.add("v2");
                    values.add("v3");
                    StaticSymbolKeys keys = new StaticSymbolKeys();
                    Assert.assertTrue(keys.of(reader, values));
                    assertKeys(keys, 1);
                    Assert.assertFalse(keys.of(reader, values));
                    assertKeys(keys, 1);

                    // Fewer new keys than values: of() looks up the new keys.
                    reader.updateSymbolCount(4);
                    Assert.assertFalse(keys.of(reader, values));
                    assertKeys(keys, 1, 2, 3);

                    reader.updateSymbolCount(2);
                    Assert.assertTrue(keys.of(reader, values));
                    assertKeys(keys, 1);

                    reader.updateSymbolCount(5);
                    Assert.assertTrue(keys.of(reader, values));
                    assertKeys(keys, 1, 2, 3);
                }
            }
        });
    }

    @Test
    public void testSymbolCapacityRebuildRestoresTheDroppedCache() throws Exception {
        // ALTER TABLE ... ALTER COLUMN ... SYMBOL CAPACITY re-opens the map's files and
        // re-indexes every value it holds, so it is the one non-destructive lever an
        // operator has over a writer that dropped its cache - and the only lever at all
        // on a WAL table, whose TRUNCATE keeps symbol maps. The rebuild used to skip
        // setupCache whenever the requested flag matched the one the writer already
        // carried, and the drop leaves that flag on, so the request could never differ.
        final long previousLimit = SymbolMapWriter.setCacheKeyBufferLimit(256);
        try {
            assertMemoryLeak(() -> {
                try (Path path = new Path().of(configuration.getDbRoot())) {
                    create(path, "x", 128, true);
                    try (
                            SymbolMapWriter writer = new SymbolMapWriter(
                                    configuration,
                                    path,
                                    "x",
                                    COLUMN_NAME_TXN_NONE,
                                    0,
                                    -1,
                                    NOOP_COLLECTOR,
                                    -1
                            )
                    ) {
                        final ObjList<String> exhausted = exhaustCache(writer);

                        writer.rebuildCapacity(configuration, path, "x", COLUMN_NAME_TXN_NONE, 1024, true);

                        Assert.assertTrue(
                                "a capacity rebuild that is still asked for a cache must hand one"
                                        + " back rather than leave the writer on the on-disk index",
                                writer.isCacheAllocated()
                        );
                        Assert.assertTrue(writer.isCached());
                        Assert.assertEquals(1024, writer.getSymbolCapacity());

                        // The rebuild re-indexed what the column already held, so the values
                        // survive at their original keys, and the fresh cache - which starts
                        // empty over a non-empty column - fills from the on-disk index rather
                        // than handing out keys of its own.
                        Assert.assertEquals(exhausted.size(), writer.getSymbolCount());
                        for (int i = 0, n = exhausted.size(); i < n; i++) {
                            Assert.assertEquals(i, writer.put(exhausted.getQuick(i)));
                            Assert.assertEquals(i, writer.put(exhausted.getQuick(i)));
                        }
                        Assert.assertEquals(exhausted.size(), writer.getSymbolCount());
                    }
                }
            });
        } finally {
            SymbolMapWriter.setCacheKeyBufferLimit(previousLimit);
        }
    }

    @Test
    public void testSymbolCountShrinkBoundsLookupAndCache() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", 8, true);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1
                        )
                ) {
                    Assert.assertEquals(0, writer.put("first"));
                    Assert.assertEquals(1, writer.put("second"));
                }

                try (
                        SymbolMapCachePool pool = new SymbolMapCachePool(new NativeMemoryBudget(1024 * 1024));
                        SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 2, pool, 0)
                ) {
                    TestUtils.assertEquals("first", reader.valueOf(0));
                    TestUtils.assertEquals("second", reader.valueOf(1));
                    Assert.assertEquals(2, reader.getCacheSize());

                    // the values stay in the shared entry, the reader's bound hides them
                    reader.updateSymbolCount(1);
                    Assert.assertEquals(1, reader.getSymbolCount());
                    Assert.assertEquals(2, reader.getCacheSize());
                    TestUtils.assertEquals("first", reader.valueOf(0));
                    Assert.assertNull(reader.valueOf(1));
                    Assert.assertNull(reader.valueBOf(1));
                    Assert.assertEquals(0, reader.keyOf("first"));
                    Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, reader.keyOf("second"));

                    reader.updateSymbolCount(0);
                    Assert.assertEquals(0, reader.getSymbolCount());
                    Assert.assertNull(reader.valueOf(0));
                    Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, reader.keyOf("first"));
                }
            }
        });
    }

    @Test
    public void testTransactionalRead() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int N = 1000000;
            Rnd rnd = new Rnd();
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", N, false);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    int prev = -1;
                    for (int i = 0; i < N; i++) {
                        CharSequence cs = rnd.nextChars(10);
                        int key = writer.put(cs);
                        Assert.assertEquals(prev + 1, key);
                        prev = key;
                    }

                    rnd.reset();
                    try (SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, N)) {
                        for (int i = 0; i < N; i++) {
                            CharSequence cs = rnd.nextChars(10);
                            TestUtils.assertEquals(cs, reader.valueOf(i));
                            Assert.assertEquals(i, reader.keyOf(cs));
                        }

                        Assert.assertNull(reader.valueOf(N));
                        Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, reader.keyOf("hola"));
                        Assert.assertEquals(N, writer.put("XYZ"));

                        // must not be able to read new symbol
                        Assert.assertNull(reader.valueOf(N));
                        Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, reader.keyOf("XYZ"));

                        reader.updateSymbolCount(N + 1);
                        TestUtils.assertEquals("XYZ", reader.valueOf(N));
                        Assert.assertEquals(N, reader.keyOf("XYZ"));
                    }
                }
            }
        });
    }

    @Test
    public void testTruncate() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int N = 1024;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", N, true);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1,
                                false
                        )
                ) {
                    Rnd rnd = new Rnd();
                    int prev = -1;
                    for (int i = 0; i < N; i++) {
                        CharSequence cs = rnd.nextChars(10);
                        int key = writer.put(cs);
                        Assert.assertEquals(prev + 1, key);
                        Assert.assertEquals(key, writer.put(cs));
                        prev = key;
                    }

                    Assert.assertEquals(N, writer.getSymbolCount());

                    writer.truncate();

                    Assert.assertEquals(0, writer.getSymbolCount());

                    // reset RND to exercise symbol cache
                    rnd.reset();
                    prev = -1;
                    for (int i = 0; i < N; i++) {
                        CharSequence cs = rnd.nextChars(10);
                        int key = writer.put(cs);
                        Assert.assertEquals(prev + 1, key);
                        Assert.assertEquals(key, writer.put(cs));
                        prev = key;
                    }
                    Assert.assertEquals(N, writer.getSymbolCount());
                }
            }
        });
    }

    @Test
    public void testTruncateKeepsFileHeaders() throws Exception {
        // TableWriter publishes zero symbol counts before it empties a map, so a process killed while the map empties
        // leaves readers and the next writer open nothing to take from its files but the headers. Such a kill can land
        // at each cut of a file: the offset file and the index key file show valid headers at all of them.
        final HeaderAtCutFacade ff = new HeaderAtCutFacade();
        assertMemoryLeak(ff, () -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", 1024, true);
                // no writer open writes to the index key file, and no symbol does but the entry of its key
                BitmapIndexWriter.testZeroedKeyBytes.set(0);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1
                        )
                ) {
                    // offsets and chars past their first page, index keys in every hash bucket
                    for (int i = 0; i < 5_000; i++) {
                        Assert.assertEquals(i, writer.put("symbol" + i));
                    }
                    Assert.assertEquals(SymbolTable.VALUE_IS_NULL, writer.put(null));
                    Assert.assertTrue(writer.getNullFlag());
                    final long sequence = ff.readNonNegativeLong(ff.keyFd, BitmapIndexUtils.KEY_RESERVED_OFFSET_SEQUENCE);
                    Assert.assertTrue(sequence > 0);

                    ff.isRecording = true;
                    writer.truncate();
                    ff.isRecording = false;

                    final String offsetHeader = "capacity=1024, cached=1, ";
                    // create() makes the index with blocks of 4 values
                    final String keyHeader = "signature=250, sequence=" + sequence + ", sequenceCheck=" + sequence
                            + ", blockValueCount=4, keyCount=";
                    // the offset file and the char file go first, while the index still holds the symbols
                    final String[] cuts = ff.cuts.toString().split("\n");
                    Assert.assertEquals(4, cuts.length);
                    Assert.assertTrue(cuts[0], cuts[0].startsWith("cut x.o: " + offsetHeader + keyHeader));
                    Assert.assertTrue(cuts[1], cuts[1].startsWith("cut x.c: " + offsetHeader + keyHeader));
                    Assert.assertEquals("cut x.k: " + offsetHeader + keyHeader + "0, valueMemSize=0, maxValue=-1", cuts[2]);
                    Assert.assertEquals("cut x.v: " + offsetHeader + keyHeader + "0, valueMemSize=0, maxValue=-1", cuts[3]);

                    // the map starts over, with its capacity and cache flag, and without the null flag
                    Assert.assertEquals(0, writer.getSymbolCount());
                    Assert.assertFalse(writer.getNullFlag());
                    Assert.assertEquals(1024, writer.getSymbolCapacity());
                    Assert.assertTrue(writer.isCached());
                    Assert.assertEquals(0, writer.put("symbol4999"));
                    Assert.assertEquals(1, writer.put("new"));
                }
                // a writer open with the zero count of the published _txn, and a reader, take the emptied files
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1
                        )
                ) {
                    Assert.assertEquals(0, writer.put("symbol7"));
                }
                Assert.assertEquals(0, BitmapIndexWriter.testZeroedKeyBytes.get());
                try (SymbolMapReaderImpl reader = new SymbolMapReaderImpl(configuration, path, "x", COLUMN_NAME_TXN_NONE, 1)) {
                    Assert.assertEquals(0, reader.keyOf("symbol7"));
                    Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, reader.keyOf("symbol4999"));
                    Assert.assertEquals("symbol7", String.valueOf(reader.valueOf(0)));
                }
            }
        });
    }

    @Test
    public void testTruncateRestoresTheDroppedCache() throws Exception {
        // A column that runs its cache's key buffer out keeps working off the on-disk
        // index, at roughly twice the cost per lookup when the column's declared
        // capacity matches its population and far more when it does not. TRUNCATE
        // empties the column, which retires the exhaustion outright, so a writer the
        // column still tells to cache has to come back cached rather than stay degraded
        // for as long as its table writer stays pooled.
        final long previousLimit = SymbolMapWriter.setCacheKeyBufferLimit(256);
        try {
            assertMemoryLeak(() -> {
                try (Path path = new Path().of(configuration.getDbRoot())) {
                    create(path, "x", 128, true);
                    try (
                            SymbolMapWriter writer = new SymbolMapWriter(
                                    configuration,
                                    path,
                                    "x",
                                    COLUMN_NAME_TXN_NONE,
                                    0,
                                    -1,
                                    NOOP_COLLECTOR,
                                    -1
                            )
                    ) {
                        final ObjList<String> exhausted = exhaustCache(writer);

                        writer.truncate();

                        Assert.assertEquals(0, writer.getSymbolCount());
                        Assert.assertTrue(
                                "TRUNCATE empties the key buffer the cache ran out of, so a column"
                                        + " that is still told to cache must get its cache back",
                                writer.isCacheAllocated()
                        );
                        Assert.assertTrue(writer.isCached());

                        // A working cache rather than an empty shell, and a bounded one:
                        // the same run of values interns from zero again, hands out the same
                        // keys, and runs the key buffer out a second time at the same point.
                        // A restored cache that could not exhaust again would mean TRUNCATE
                        // had handed out an unbounded one.
                        final ObjList<String> second = exhaustCache(writer);
                        Assert.assertEquals(exhausted.size(), second.size());
                        for (int i = 0, n = exhausted.size(); i < n; i++) {
                            Assert.assertEquals(exhausted.getQuick(i), second.getQuick(i));
                        }
                    }
                }
            });
        } finally {
            SymbolMapWriter.setCacheKeyBufferLimit(previousLimit);
        }
    }

    @Test
    public void testUpdateCacheFlagOffReleasesTheCache() throws Exception {
        // ALTER TABLE ... ALTER COLUMN ... NOCACHE lands here, on the writer already
        // serving the column - nothing re-opens it. put() dispatches on the cache rather
        // than on the flag, because a cache dropped on key-buffer exhaustion leaves the
        // flag on, so a NOCACHE that wrote only the flag would leave the writer caching
        // and leave the cache's native buffers charged to NATIVE_TABLE_WRITER until the
        // table writer leaves the pool - for a column the user just asked not to cache.
        assertMemoryLeak(() -> {
            final int values = 10_000;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", 16, true);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1
                        )
                ) {
                    for (int i = 0; i < values; i++) {
                        Assert.assertEquals(i, writer.put("key" + i));
                    }
                    Assert.assertTrue("the column asked for a cache and must have got one", writer.isCacheAllocated());

                    final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_WRITER);
                    writer.updateCacheFlag(false);
                    final long after = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_WRITER);

                    // The cache is the writer's only NATIVE_TABLE_WRITER allocation - its
                    // mapped files are charged to MMAP_INDEX_WRITER - so the whole of this
                    // difference is the cache going back to the allocator.
                    Assert.assertTrue(
                            "NOCACHE must hand the cache's native buffers back [before=" + before
                                    + ", after=" + after + ']',
                            after < before
                    );
                    Assert.assertFalse(writer.isCacheAllocated());
                    Assert.assertFalse(writer.isCached());

                    // Still a working map: every key interned while the cache was alive
                    // resolves to the same key off the on-disk index, new values still
                    // append sequentially, and neither re-establishes a cache.
                    for (int i = 0; i < values; i++) {
                        Assert.assertEquals(i, writer.put("key" + i));
                    }
                    for (int i = 0; i < 32; i++) {
                        Assert.assertEquals(values + i, writer.put("later" + i));
                    }
                    Assert.assertFalse(writer.isCacheAllocated());
                    Assert.assertEquals(values + 32, writer.getSymbolCount());

                    // A capacity rebuild re-runs the cache decision, and its gate admits a
                    // writer whose flag is on but whose cache is gone. A column turned
                    // NOCACHE carries the flag off, so the rebuild must leave it uncached
                    // rather than hand the cache back through that arm.
                    writer.rebuildCapacity(configuration, path, "x", COLUMN_NAME_TXN_NONE, 1024, false);
                    Assert.assertFalse(
                            "a capacity rebuild of a NOCACHE column must not re-establish its cache",
                            writer.isCacheAllocated()
                    );
                    Assert.assertFalse(writer.isCached());
                }

                // ...and the header carries the answer, so the next writer over the same
                // files opens uncached too.
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path.of(configuration.getDbRoot()),
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                values + 32,
                                -1,
                                NOOP_COLLECTOR,
                                -1
                        )
                ) {
                    Assert.assertFalse(writer.isCached());
                    Assert.assertFalse(writer.isCacheAllocated());
                    Assert.assertEquals(0, writer.put("key0"));
                }
            }
        });
    }

    @Test
    public void testUpdateCacheFlagOnEstablishesTheCache() throws Exception {
        // The reverse direction, ALTER TABLE ... ALTER COLUMN ... CACHE. The writer
        // serving a NOCACHE column holds no cache, so raising the flag alone would leave
        // put() on the on-disk index and the column no faster than it was.
        assertMemoryLeak(() -> {
            final int values = 10_000;
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", 16, false);
                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path,
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                0,
                                -1,
                                NOOP_COLLECTOR,
                                -1
                        )
                ) {
                    for (int i = 0; i < values; i++) {
                        Assert.assertEquals(i, writer.put("key" + i));
                    }
                    Assert.assertFalse("the column asked for no cache", writer.isCacheAllocated());

                    final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_WRITER);
                    writer.updateCacheFlag(true);
                    final long after = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_WRITER);

                    Assert.assertTrue(
                            "CACHE must build the cache the column now asks for [before=" + before
                                    + ", after=" + after + ']',
                            after > before
                    );
                    Assert.assertTrue(writer.isCacheAllocated());
                    Assert.assertTrue(writer.isCached());

                    // The new cache starts empty over a non-empty column, so the first
                    // lookup of each value comes off the on-disk index and the second off
                    // the cache. Both must give the key the value already had.
                    for (int i = 0; i < values; i++) {
                        Assert.assertEquals(i, writer.put("key" + i));
                        Assert.assertEquals(i, writer.put("key" + i));
                    }
                    Assert.assertEquals(values, writer.put("later"));
                    Assert.assertEquals(values, writer.put("later"));
                    Assert.assertEquals(values + 1, writer.getSymbolCount());
                }

                try (
                        SymbolMapWriter writer = new SymbolMapWriter(
                                configuration,
                                path.of(configuration.getDbRoot()),
                                "x",
                                COLUMN_NAME_TXN_NONE,
                                values + 1,
                                -1,
                                NOOP_COLLECTOR,
                                -1
                        )
                ) {
                    Assert.assertTrue(writer.isCached());
                    Assert.assertTrue(writer.isCacheAllocated());
                    Assert.assertEquals(0, writer.put("key0"));
                }
            }
        });
    }

    private int addRange(SymbolMapWriter w, int lo, int hi, Rnd rnd, ObjList<CharSequence> symbolList, IntList indexList, String prefix) {
        LOG.info().$("Resetting range [").$(lo).$(", ").$(hi).$("]").$();

        symbolList.setPos(hi);
        indexList.setPos(hi);
        for (int i = lo; i < hi; i++) {
            int id = i + rnd.nextInt(hi * 2);
            String symbol = id % 3 == 0 ? "" : prefix + id;
            int symi = w.put(symbol);
            symbolList.setQuick(i, symbol);
            indexList.setQuick(i, symi);
        }

        // Read back all and check
        int symMax = 0;
        for (int i = 0; i < hi; i++) {
            int symi = w.put(symbolList.getQuick(i));
            Assert.assertEquals(indexList.get(i), symi);
            symMax = Math.max(symMax, symi);
        }
        return symMax;
    }

    private void assertAlternatingLookups(SymbolMapReaderImpl reader, StaticSymbolTable view, String stored, String missing, int rounds) {
        for (int i = 0; i < rounds; i++) {
            Assert.assertEquals(0, reader.keyOf(stored));
            Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, reader.keyOf(missing));
            Assert.assertEquals(0, view.keyOf(stored));
            Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, view.keyOf(missing));
        }
    }

    /**
     * Closes a cached symbol map writer while the release of one of its mapped files
     * fails, and asserts the off-heap value-to-key cache still went back to the
     * allocator. {@code failingFileSuffix} picks which file's release raises: ".c"
     * fails inside the char memory's own close, ".v" fails one level down, inside
     * {@link io.questdb.cairo.idx.BitmapIndexWriter#close()}.
     * <p>
     * The failure lands on the file's truncate, which
     * {@link io.questdb.cairo.vm.Vm#bestEffortClose} reaches after the mapping is gone
     * and before the descriptor's own close in the enclosing finally. So the file the
     * facade fails releases everything it owns and still raises, and every resource
     * this test can leak belongs to the writer rather than to the injection.
     */
    private void assertCloseReleasesCacheWhenReleaseFails(String failingFileSuffix) throws Exception {
        final AtomicLong failingFd = new AtomicLong(-1);
        final AtomicBoolean isArmed = new AtomicBoolean();
        final FilesFacade failingFf = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (Utf8s.endsWithAscii(name, failingFileSuffix)) {
                    failingFd.set(fd);
                }
                return fd;
            }

            @Override
            public boolean truncate(long fd, long size) {
                if (isArmed.get() && fd == failingFd.get()) {
                    throw CairoException.critical(0).put("injected truncate failure");
                }
                return super.truncate(fd, size);
            }
        };

        assertMemoryLeak(failingFf, () -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                create(path, "x", 64, true);
                final SymbolMapWriter writer = new SymbolMapWriter(
                        configuration,
                        path,
                        "x",
                        COLUMN_NAME_TXN_NONE,
                        0,
                        -1,
                        NOOP_COLLECTOR,
                        -1
                );
                for (int i = 0; i < 32; i++) {
                    Assert.assertEquals(i, writer.put("symbol" + i));
                }
                Assert.assertTrue("the column asked for a cache and must have got one", writer.isCacheAllocated());

                isArmed.set(true);
                try {
                    writer.close();
                    Assert.fail("close() must surface the release failure the facade injected");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "injected truncate failure");
                } finally {
                    isArmed.set(false);
                }

                // The cache is two native buffers. A release step that raises before the
                // writer gets to them strands them for the life of the process, since
                // nothing else references them once the writer is gone.
                Assert.assertFalse(
                        "close() must release the off-heap cache even when another release fails",
                        writer.isCacheAllocated()
                );
            }
        });
    }

    private void assertFilterBySymbolWhileWriterHoldsUncommittedSymbols(boolean isWal) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL CAPACITY 128) TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
            execute(insertAccounts(1, 40));
            if (isWal) {
                drainWalQueue();
            }
            // The first run leaves a reader in the pool. The leak check of assertQuery() would
            // release that reader, so the queries below skip it; assertMemoryLeak() covers them.
            assertQuery("SELECT s FROM t WHERE s = 'acct-20'").noLeakCheck().returns("s\nacct-20\n");
            try (TableWriter writer = getWriter("t")) {
                // The writer adds new symbols and does not commit them.
                for (int i = 41; i <= 200; i++) {
                    if (isWal) {
                        // WAL apply adds a transaction's symbols to the symbol map ahead of the
                        // commit, as this does. A WAL table's writer takes no rows directly.
                        writer.getSymbolMapWriter(1).put("acct-" + i);
                    } else {
                        final TableWriter.Row row = writer.newRow(i * 1_000_000L);
                        row.putSym(1, "acct-" + i);
                        row.append();
                    }
                }
                // The pooled reader serves these queries, at the transaction before the new symbols.
                for (int i = 1; i <= 40; i++) {
                    assertQuery("SELECT s FROM t WHERE s = 'acct-" + i + "'").noLeakCheck().returns("s\nacct-" + i + "\n");
                }
                assertQuery("SELECT s FROM t WHERE s = 'acct-41'").noLeakCheck().returns("s\n");
                writer.rollback();
            }
            assertQuery("SELECT count() FROM t").noRandomAccess().expectSize().returns("count\n40\n");
        });
    }

    private void destroySymbolFilesOffsets(Path path, String name, int cleanCount, Rnd rnd) {
        int plen = path.size();
        try {
            FilesFacade ff = configuration.getFilesFacade();
            offsetFileName(path.trimTo(plen), name, -1);
            long size = ff.length(path.$());

            long fd = TableUtils.openRW(ff, path.$(), LOG, configuration.getWriterFileOpenOpts());
            long address = TableUtils.mapRW(ff, fd, size, MemoryTag.MMAP_DEFAULT);
            for (long i = keyToOffset(cleanCount); i + 4 < size; i += 4) {
                Unsafe.putInt(address + i, rnd.nextInt());
            }

            ff.munmap(address, size, MemoryTag.MMAP_DEFAULT);
            ff.close(fd);

        } finally {
            path.trimTo(plen);
        }
    }

    @Test
    public void testWriterCacheIsOffHeapAndReleased() throws Exception {
        // The writer's value-to-key cache holds its keys in unmanaged memory, so it
        // shows up under NATIVE_TABLE_WRITER rather than on the Java heap, and it has
        // to be released on close - the enclosing assertMemoryLeak is what proves the
        // second half. Measured as the difference between a cached and an uncached
        // writer over the same values, so the writer's other native structures, which
        // are identical between the two, cancel out.
        TestUtils.assertMemoryLeak(() -> {
            final int values = 10_000;
            Assert.assertTrue(taggedBytesForWriter("cached", true, values) > taggedBytesForWriter("plain", false, values));
        });
    }

    private static void assertCount(RecordCursorFactory factory, int executions, long expected) throws Exception {
        for (int i = 0; i < executions; i++) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(expected, cursor.getRecord().getLong(0));
            }
        }
    }

    private static void assertKeys(StaticSymbolKeys keys, int... expected) {
        for (int key = 0, e = 0; key < 5; key++) {
            final boolean isExpected = e < expected.length && expected[e] == key;
            Assert.assertEquals("key " + key, isExpected, keys.contains(key));
            if (isExpected) {
                e++;
            }
        }
    }

    private static long address(CharSequence value) {
        Assert.assertNotNull(value);
        return ((DirectString) value).lo();
    }

    private static void createMap(Path path, String name, String prefix, int count, int longKey, int suffixLength) {
        create(path, name, Numbers.ceilPow2(count), true);
        try (SymbolMapWriter writer = new SymbolMapWriter(configuration, path, name, COLUMN_NAME_TXN_NONE, 0, -1, NOOP_COLLECTOR, -1)) {
            for (int key = 0; key < count; key++) {
                String value = prefix + key;
                if (key == longKey) {
                    value += "x".repeat(suffixLength);
                }
                Assert.assertEquals(key, writer.put(value));
            }
        }
    }

    /**
     * Interns distinct values into {@code writer} until its cache runs the key buffer out
     * and the writer drops it, and returns every value interned along the way - the last of
     * them is the one whose insert tripped the drop, so that one went in through the on-disk
     * fallback. The caller has to have lowered
     * {@link SymbolMapWriter#setCacheKeyBufferLimit(long)} first; at the production ceiling
     * getting here takes eight gigabytes of distinct keys.
     */
    private static void assertSortedKeys(SymbolMapReaderImpl reader, int... expected) {
        final IntList actual = new IntList();
        actual.add(-1);
        reader.copySortedKeysTo(actual);
        Assert.assertEquals(expected.length + 1, actual.size());
        try (DirectIntList directActual = new DirectIntList(1, MemoryTag.NATIVE_DEFAULT)) {
            directActual.add(-1);
            reader.copySortedKeysTo(directActual);
            Assert.assertEquals(expected.length + 1, directActual.size());
            for (int i = 0; i <= expected.length; i++) {
                final int expectedKey = i == 0 ? -1 : expected[i - 1];
                Assert.assertEquals(expectedKey, actual.getQuick(i));
                Assert.assertEquals(expectedKey, directActual.get(i));
            }
        }
    }

    private static ObjList<String> exhaustCache(SymbolMapWriter writer) {
        Assert.assertTrue("the column asked for a cache", writer.isCached());
        Assert.assertTrue("...and got one", writer.isCacheAllocated());
        final ObjList<String> symbols = new ObjList<>();
        while (writer.isCacheAllocated() && symbols.size() < 64) {
            final String symbol = "cached-symbol-" + symbols.size();
            Assert.assertEquals(symbols.size(), writer.put(symbol));
            symbols.add(symbol);
        }
        Assert.assertFalse(
                "the cache must be dropped once its key buffer is exhausted, rather than"
                        + " grown past what it can address",
                writer.isCacheAllocated()
        );
        // The same floor the exhaustion case asserts: a sizing change that collapsed the
        // cached run to a single insert would leave every caller of this exercising the
        // fallback over almost nothing.
        Assert.assertTrue(
                "the cached run was " + symbols.size() + " symbols, too short to exercise"
                        + " the cache before the drop",
                symbols.size() >= 5
        );
        return symbols;
    }

    private static String insertAccounts(int from, int to) {
        final StringSink sql = new StringSink();
        sql.put("INSERT INTO t VALUES ");
        for (int i = from; i <= to; i++) {
            if (i > from) {
                sql.put(", ");
            }
            sql.put('(').put(i * 1_000_000L).put("::TIMESTAMP, 'acct-").put(i).put("')");
        }
        return sql.toString();
    }

    private static long offsetFileLength(Path path, CharSequence name) {
        final int pathSize = path.size();
        try {
            return configuration.getFilesFacade().length(offsetFileName(path, name, COLUMN_NAME_TXN_NONE));
        } finally {
            path.trimTo(pathSize);
        }
    }

    // a writer of the map name with no symbols, which create() makes
    private static SymbolMapWriter openWriter(Path path, CharSequence name) {
        return new SymbolMapWriter(configuration, path, name, COLUMN_NAME_TXN_NONE, 0, -1, NOOP_COLLECTOR, -1);
    }

    private static long readOffsetFileLong(Path path, CharSequence name, long offset, long tempMem8b) {
        final int pathSize = path.size();
        try {
            return TableUtils.readLongAtOffset(
                    configuration.getFilesFacade(),
                    offsetFileName(path, name, COLUMN_NAME_TXN_NONE),
                    tempMem8b,
                    offset
            );
        } finally {
            path.trimTo(pathSize);
        }
    }

    /**
     * Peak NATIVE_TABLE_WRITER bytes a symbol map writer holds after interning
     * {@code values} distinct values, over its own baseline. The writer is closed
     * before returning, so the caller's leak check also covers the release path.
     */
    private static long taggedBytesForWriter(CharSequence name, boolean useCache, int values) {
        try (Path path = new Path().of(configuration.getDbRoot())) {
            create(path, name, 16, useCache);
            final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_WRITER);
            try (SymbolMapWriter writer = new SymbolMapWriter(
                    configuration,
                    path,
                    name,
                    COLUMN_NAME_TXN_NONE,
                    0,
                    -1,
                    NOOP_COLLECTOR,
                    -1
            )) {
                Assert.assertEquals(useCache, writer.isCached());
                for (int i = 0; i < values; i++) {
                    writer.put("key" + i);
                }
                return Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_WRITER) - before;
            }
        }
    }


    private static void writeOffsetFileLong(Path path, CharSequence name, long offset, long value, long tempMem8b) {
        final FilesFacade ff = configuration.getFilesFacade();
        final int pathSize = path.size();
        final LPSZ offsetFile = offsetFileName(path, name, COLUMN_NAME_TXN_NONE);
        final long fd = TableUtils.openRW(ff, offsetFile, LOG, configuration.getWriterFileOpenOpts());
        try {
            Unsafe.putLong(tempMem8b, value);
            Assert.assertEquals(Long.BYTES, ff.write(fd, tempMem8b, Long.BYTES, offset));
        } finally {
            ff.close(fd);
            path.trimTo(pathSize);
        }
    }

    // Records the headers of x.o and x.k at each cut of a map file while recording: where a process kill can land.
    private static class HeaderAtCutFacade extends TestFilesFacadeImpl {
        private final StringSink cuts = new StringSink();
        private boolean isRecording;
        private long charFd = -1;
        private long keyFd = -1;
        private long offsetFd = -1;
        private long valueFd = -1;

        @Override
        public long openRW(LPSZ name, int opts) {
            final long fd = super.openRW(name, opts);
            if (Utf8s.endsWithAscii(name, "x.o")) {
                offsetFd = fd;
            } else if (Utf8s.endsWithAscii(name, "x.c")) {
                charFd = fd;
            } else if (Utf8s.endsWithAscii(name, "x.k")) {
                keyFd = fd;
            } else if (Utf8s.endsWithAscii(name, "x.v")) {
                valueFd = fd;
            }
            return fd;
        }

        @Override
        public boolean truncate(long fd, long size) {
            if (isRecording) {
                final String file = fd == offsetFd ? "x.o" : fd == charFd ? "x.c" : fd == keyFd ? "x.k" : fd == valueFd ? "x.v" : "?";
                cuts.put("cut ").put(file)
                        .put(": capacity=").put(readNonNegativeInt(offsetFd, SymbolMapWriter.HEADER_CAPACITY))
                        .put(", cached=").put((int) readNonNegativeByte(offsetFd, SymbolMapWriter.HEADER_CACHE_ENABLED))
                        .put(", ").put(BitmapIndexTest.readKeyFileHeader(this, keyFd))
                        .put('\n');
            }
            return super.truncate(fd, size);
        }
    }

    // Fails, once armed, the length or the read of the last offset file opened read-only, and disarms
    // Counts the checks for room that a stopped cache makes, and runs onReserve once inside the next
    // reservation, while the cache that reserves holds its load lock.
    private static class ProbeBudget extends NativeMemoryBudget {
        private Runnable onReserve;
        private int roomChecks;

        private ProbeBudget(long limit) {
            super(limit);
        }

        @Override
        public boolean hasRoomFor(long bytes) {
            roomChecks++;
            return super.hasRoomFor(bytes);
        }

        @Override
        public boolean tryReserve(long bytes) {
            final Runnable hook = onReserve;
            if (hook != null) {
                onReserve = null;
                hook.run();
            }
            return super.tryReserve(bytes);
        }
    }

    private static class UnreadableOffsetFileFacade extends TestFilesFacadeImpl {
        private boolean isLengthFailing;
        private boolean isReadFailing;
        private long offsetFd = -1;

        @Override
        public long length(long fd) {
            if (isLengthFailing && fd == offsetFd) {
                isLengthFailing = false;
                // what FilesFacadeImpl.length() throws when fstat fails
                throw CairoException.critical(5).put("Checking file size failed");
            }
            return super.length(fd);
        }

        @Override
        public long openRO(LPSZ name) {
            final long fd = super.openRO(name);
            if (Utf8s.endsWithAscii(name, ".o")) {
                offsetFd = fd;
            }
            return fd;
        }

        @Override
        public long read(long fd, long buf, long len, long offset) {
            if (isReadFailing && fd == offsetFd) {
                isReadFailing = false;
                return -1;
            }
            return super.read(fd, buf, len, offset);
        }
    }
}
