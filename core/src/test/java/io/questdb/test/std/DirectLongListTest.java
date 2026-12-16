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
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.test.tools.LimitedMemoryTracker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

import static io.questdb.test.tools.TestUtils.assertMemoryLeak;

public class DirectLongListTest {
    private static final Log LOG = LogFactory.getLog(DirectLongListTest.class);

    @Test
    public void test128BitSort() throws Exception {
        assertMemoryLeak(() -> {
            try (DirectLongList list = new DirectLongList(256, MemoryTag.NATIVE_LONG_LIST)) {
                final int N = 100;
                for (int i = 0; i < N; i++) {
                    list.add((100 - i - 1) / 10);
                    list.add((100 - i - 1));
                }

                Vect.sort128BitAscInPlace(list.getAddress(), list.size() / 2);

                for (int i = 0; i < 100; i++) {
                    Assert.assertEquals(i / 10, list.get(i * 2));
                    Assert.assertEquals(i, list.get(i * 2 + 1));
                }
            }
        });
    }

    @Test
    public void test128BitSortFuzzTest() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);

        int size = 1024 * 1024;
        int range = Integer.MAX_VALUE - 1;

        assertMemoryLeak(() -> {
            try (DirectLongList list = new DirectLongList(size, MemoryTag.NATIVE_LONG_LIST)) {
                long[] longList = new long[size];
                for (int i = 0; i < size; i++) {
                    int rnd1 = Math.abs(rnd.nextInt() % (range));
                    int rnd2 = Math.abs(rnd.nextShort());

                    list.add(rnd1);
                    list.add(rnd2);

                    longList[i] = Numbers.encodeLowHighInts(rnd1, rnd2);
                    assert longList[i] >= 0;
                }

                Vect.sort128BitAscInPlace(list.getAddress(), list.size() / 2);
                Arrays.sort(longList);

                for (int i = 0; i < size; i++) {
                    int rnd1 = (int) list.get(2 * i);
                    int rnd2 = (int) list.get(2 * i + 1);

                    int expectedLow = Numbers.decodeLowInt(longList[i]);
                    int expectedHi = Numbers.decodeHighInt(longList[i]);

                    Assert.assertEquals(expectedLow, rnd1);
                    Assert.assertEquals(expectedHi, rnd2);
                }
            }
        });
    }

    @Test
    public void testAddAll() {
        try (
                DirectLongList list = new DirectLongList(256, MemoryTag.NATIVE_LONG_LIST);
                DirectLongList list2 = new DirectLongList(256, MemoryTag.NATIVE_LONG_LIST)
        ) {
            final int N = 100;
            for (int i = 0; i < N; i++) {
                list.add(i);
                list2.add(N + i);
            }
            list.addAll(list2);
            Assert.assertEquals(256, list.getCapacity());
            Assert.assertEquals(2 * N, list.size());
            for (long i = 0; i < list.size(); i++) {
                Assert.assertEquals(i, list.get(i));
            }
        }
    }

    @Test
    public void testAddAllExpand() {
        try (
                DirectLongList list = new DirectLongList(128, MemoryTag.NATIVE_LONG_LIST);
                DirectLongList list2 = new DirectLongList(128, MemoryTag.NATIVE_LONG_LIST)
        ) {
            final int N = 100;
            for (int i = 0; i < N; i++) {
                list.add(i);
                list2.add(N + i);
            }
            list.addAll(list2);
            Assert.assertEquals(200, list.getCapacity()); // 128 + 100 - 28
            Assert.assertEquals(2 * N, list.size());
            for (long i = 0; i < list.size(); i++) {
                Assert.assertEquals(i, list.get(i));
            }
        }
    }

    @Test
    public void testBinarySearchFuzz() {
        final int N = 997; // prime
        final int skipRate = 4;
        final int dupeRate = 8;
        final int dupeCountBound = 4;
        for (int c = 0; c < N; c++) {
            for (int i = 0; i < skipRate; i++) {
                for (int j = 0; j < dupeRate; j++) {
                    for (int k = 1; k < dupeCountBound; k++) {
                        testBinarySearchFuzz0(c, i, j, k);
                    }
                }
            }
        }

        testBinarySearchFuzz0(1, 0, 1, 1024);
    }

    @Test
    public void testCapacityAndSize() {
        // use logger so that static memory allocation happens before our control measurement
        LOG.info().$("testCapacityAndSize").$();
        long expected = Unsafe.getMemUsed();
        try (DirectLongList list = new DirectLongList(1024, MemoryTag.NATIVE_LONG_LIST)) {
            Assert.assertEquals(1024, list.getCapacity());

            list.setCapacity(2048);
            Assert.assertEquals(2048, list.getCapacity());
            // verify that extend also shrinks capacity
            list.setCapacity(1024);
            Assert.assertEquals(1024, list.getCapacity());

            Assert.assertEquals(0, list.size());
            long addr = list.getAddress();
            Unsafe.putLong(addr, 42);
            Assert.assertEquals(42, list.get(0));
            for (long i = 0; i < list.getCapacity(); i++) {
                list.add(i);
            }
            for (long i = 0; i < list.size(); i++) {
                Assert.assertEquals(i, list.get(i));
            }
            list.zero();
            list.clear();
            Assert.assertEquals(0, list.size());
            for (long i = 0; i < list.getCapacity(); i++) {
                Assert.assertEquals(0, list.get(i));
            }
            list.setPos(42);
            Assert.assertEquals(42, list.size());
            list.clear();
            Assert.assertEquals(0, list.size());
        }
        Assert.assertEquals(expected, Unsafe.getMemUsed());
    }

    @Test
    public void testEnsureCapacityGrowsLikeAdd() throws Exception {
        assertMemoryLeak(() -> {
            // One long at a time, a closed list starts at its initial capacity and doubles from there, as add()
            // grows it: 1_000 longs from 256 take 256, 512 and 1_024 longs, three realloc() calls.
            assertOneLongAtATimeGrowth(256, 1_000, 3, 1_024);
            // Without an initial capacity there is no floor: 1, 2, 4, .., 1_024 longs, eleven calls.
            assertOneLongAtATimeGrowth(0, 1_000, 11, 1_024);

            // A parallel SAMPLE BY frame's values: 64 longs of initial capacity, a 2-long bucket at a time, placed
            // by setPos(). 100 buckets need 200 longs: 64, 128 and 256 longs, three calls, where growing from one
            // bucket would take eight (2, 4, .., 256).
            try (DirectLongList list = new DirectLongList(64, MemoryTag.NATIVE_LONG_LIST, true)) {
                final long reallocCount = Unsafe.getReallocCount();
                for (long bucket = 0; bucket < 100; bucket++) {
                    list.ensureCapacity(2);
                    final long valueAddress = list.getAddress() + bucket * 2 * Long.BYTES;
                    Unsafe.putLong(valueAddress, bucket);
                    Unsafe.putLong(valueAddress + Long.BYTES, -bucket);
                    list.setPos((bucket + 1) * 2);
                }
                Assert.assertEquals(3, Unsafe.getReallocCount() - reallocCount);
                Assert.assertEquals(256, list.getCapacity());
                Assert.assertEquals(200, list.size());
                for (long bucket = 0; bucket < 100; bucket++) {
                    Assert.assertEquals(bucket, list.get(2 * bucket));
                    Assert.assertEquals(-bucket, list.get(2 * bucket + 1));
                }
            }

            // A window join's result slot: 256 longs of initial capacity, a 2-long value at a time at the append
            // address. 1_000 values need 2_000 longs: 256, 512, 1_024 and 2_048 longs, four calls, where growing
            // from one value would take eleven (2, 4, .., 2_048).
            try (DirectLongList list = new DirectLongList(256, MemoryTag.NATIVE_LONG_LIST, true)) {
                final long reallocCount = Unsafe.getReallocCount();
                for (long value = 0; value < 1_000; value++) {
                    list.ensureCapacity(2);
                    Unsafe.putLong(list.getAppendAddress(), value);
                    Unsafe.putLong(list.getAppendAddress() + Long.BYTES, value * value);
                    list.skip(2);
                }
                Assert.assertEquals(4, Unsafe.getReallocCount() - reallocCount);
                Assert.assertEquals(2_048, list.getCapacity());
                Assert.assertEquals(2_000, list.size());
                for (long value = 0; value < 1_000; value++) {
                    Assert.assertEquals(value, list.get(2 * value));
                    Assert.assertEquals(value * value, list.get(2 * value + 1));
                }
            }

            // Only a closed list takes the initial capacity: an open list below it doubles from its own capacity.
            try (DirectLongList list = new DirectLongList(256, MemoryTag.NATIVE_LONG_LIST, true)) {
                list.setCapacityDiscard(2);
                list.set(0, 11);
                list.set(1, 22);
                list.skip(2);
                list.ensureCapacity(1);
                Assert.assertEquals(4, list.getCapacity());
                list.set(2, 33);
                list.skip(1);
                // A request above the doubling grows the capacity by the request: 4 + 10 longs.
                list.ensureCapacity(10);
                Assert.assertEquals(14, list.getCapacity());
                Assert.assertEquals(3, list.size());
                Assert.assertEquals("[11, 22, 33]", list.toString());
            }
        });
    }

    @Test
    public void testEnsureCapacityOnClosedList() throws Exception {
        // A closed list grows to the larger of its initial capacity and the request in one realloc() call, as add()
        // grows it; a request for zero longs or fewer, LONG NULL included, allocates nothing. The initial capacities
        // cover no floor (0), tiny lists, a parallel SAMPLE BY frame's values (64 longs), the row-id list default
        // (256 longs) and the encoded sort's entry buffer (16_384 longs).
        assertMemoryLeak(() -> {
            for (long initialCapacity : new long[]{0, 1, 4, 64, 256, 16_384}) {
                final LongList requests = new LongList();
                for (long required : new long[]{Numbers.LONG_NULL, -1, 0, 1, initialCapacity - 1, initialCapacity, initialCapacity + 1, 4 * initialCapacity + 3}) {
                    if (requests.indexOf(required) < 0) {
                        requests.add(required);
                    }
                }
                for (int i = 0, n = requests.size(); i < n; i++) {
                    final long required = requests.getQuick(i);
                    final String description = "initialCapacity=" + initialCapacity + ", required=" + required;
                    final long expectedCapacity = required > 0 ? Math.max(initialCapacity, required) : 0;
                    try (DirectLongList list = new DirectLongList(initialCapacity, MemoryTag.NATIVE_LONG_LIST, true)) {
                        final long memUsed = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LONG_LIST);
                        final long reallocCount = Unsafe.getReallocCount();
                        final long mallocCount = Unsafe.getMallocCount();
                        final long freeCount = Unsafe.getFreeCount();
                        list.ensureCapacity(required);
                        Assert.assertEquals(description, required > 0 ? 1 : 0, Unsafe.getReallocCount() - reallocCount);
                        Assert.assertEquals(description, 0, Unsafe.getMallocCount() - mallocCount);
                        Assert.assertEquals(description, 0, Unsafe.getFreeCount() - freeCount);
                        Assert.assertEquals(description, expectedCapacity, list.getCapacity());
                        Assert.assertEquals(description, 0, list.size());
                        Assert.assertEquals(description, expectedCapacity * Long.BYTES, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LONG_LIST) - memUsed);
                        if (required <= 0) {
                            Assert.assertEquals(description, 0, list.getAddress());
                            continue;
                        }
                        Assert.assertNotEquals(description, 0, list.getAddress());
                        // The requested longs fit at the append address.
                        final long appendAddress = list.getAppendAddress();
                        for (long j = 0; j < required; j++) {
                            Unsafe.putLong(appendAddress + j * Long.BYTES, 3 * j + 1);
                        }
                        list.skip(required);
                        Assert.assertEquals(description, required, list.size());
                        for (long j = 0; j < required; j++) {
                            Assert.assertEquals(description, 3 * j + 1, list.get(j));
                        }
                        final long freeCountBeforeClose = Unsafe.getFreeCount();
                        list.close();
                        Assert.assertEquals(description, 1, Unsafe.getFreeCount() - freeCountBeforeClose);
                        Assert.assertEquals(description, memUsed, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LONG_LIST));
                        // A list that close() emptied starts at its initial capacity again.
                        list.ensureCapacity(required);
                        Assert.assertEquals(description, expectedCapacity, list.getCapacity());
                        Assert.assertEquals(description, 0, list.size());
                    }
                }
            }
        });
    }

    @Test
    public void testEnsureCapacityOnClosedListMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            // A per-query limit below the initial capacity fails the first growth of a closed list, even for a
            // request that the limit admits: the failure names the initial capacity, 256 longs = 2_048 bytes, and
            // leaves the list closed and the tracker empty.
            try (
                    LimitedMemoryTracker tracker = new LimitedMemoryTracker(1_024);
                    DirectLongList list = new DirectLongList(256, MemoryTag.NATIVE_LONG_LIST, true)
            ) {
                list.setMemoryTracker(tracker);
                final long reallocCount = Unsafe.getReallocCount();
                final long freeCount = Unsafe.getFreeCount();
                try {
                    list.ensureCapacity(4);
                    Assert.fail("expected the per-query limit to fail the initial capacity");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    TestUtils.assertContains(e.getFlyweightMessage(), "size=2048");
                }
                Assert.assertEquals(0, list.getAddress());
                Assert.assertEquals(0, list.getCapacity());
                Assert.assertEquals(0, list.size());
                Assert.assertEquals(0, tracker.getUsed());
                Assert.assertEquals(0, Unsafe.getReallocCount() - reallocCount);
                list.close();
                Assert.assertEquals(0, Unsafe.getFreeCount() - freeCount);

                // Once the limit admits the initial capacity the list takes it. A doubling past the limit then
                // fails on its 2_048 added bytes and keeps the block with its values.
                tracker.setLimit(2_048);
                list.ensureCapacity(4);
                Assert.assertEquals(256, list.getCapacity());
                Assert.assertEquals(2_048, tracker.getUsed());
                for (int i = 0; i < 256; i++) {
                    list.add(i);
                }
                try {
                    list.ensureCapacity(1);
                    Assert.fail("expected the per-query limit to fail the doubling");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    TestUtils.assertContains(e.getFlyweightMessage(), "size=2048");
                }
                Assert.assertEquals(256, list.getCapacity());
                Assert.assertEquals(256, list.size());
                for (int i = 0; i < 256; i++) {
                    Assert.assertEquals(i, list.get(i));
                }
                Assert.assertEquals(2_048, tracker.getUsed());
                list.close();
                Assert.assertEquals(0, tracker.getUsed());
            }

            // The global RSS limit fails a list without a tracker the same way: 131_072 longs = 1 MiB of initial
            // capacity against 512 KiB of headroom.
            final long rssMemLimit = Unsafe.getRssMemLimit();
            try (DirectLongList list = new DirectLongList(131_072, MemoryTag.NATIVE_LONG_LIST, true)) {
                Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 512 * 1024);
                try {
                    list.ensureCapacity(4);
                    Assert.fail("expected the global RSS limit to fail the initial capacity");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "global RSS memory limit exceeded");
                    TestUtils.assertContains(e.getFlyweightMessage(), "size=1048576");
                } finally {
                    Unsafe.setRssMemLimit(rssMemLimit);
                }
                Assert.assertEquals(0, list.getAddress());
                Assert.assertEquals(0, list.getCapacity());
                Assert.assertEquals(0, list.size());
                list.ensureCapacity(4);
                Assert.assertEquals(131_072, list.getCapacity());
            }
        });
    }

    @Test
    public void testResizeMemLeak() {
        // use logger so that static memory allocation happens before our control measurement
        LOG.info().$("testResizeMemLeak").$();
        long expected = Unsafe.getMemUsed();
        try (DirectLongList list = new DirectLongList(1024, MemoryTag.NATIVE_LONG_LIST)) {
            for (int i = 0; i < 1_000_000; i++) {
                list.add(i);
            }
        }
        Assert.assertEquals(expected, Unsafe.getMemUsed());
    }

    @Test
    public void testSearch() {
        try (DirectLongList list = new DirectLongList(256, MemoryTag.NATIVE_LONG_LIST)) {
            final int N = 100;
            for (int i = 0; i < N; i++) {
                list.add(i);
            }
            Assert.assertEquals(N / 2, list.scanSearch(N / 2, 0, list.size()));
            Assert.assertEquals(N / 2, list.binarySearch(N / 2, Vect.BIN_SEARCH_SCAN_UP));
        }
    }

    @Test
    public void testSearch2() {
        final int N = 100;
        try (DirectLongList list = new DirectLongList(N, MemoryTag.NATIVE_LONG_LIST)) {
            for (int i = 0; i < N; i++) {
                list.add(2 * i);
            }

            for (int i = 0; i < N; i++) {
                Assert.assertEquals(i, list.binarySearch(2 * i, Vect.BIN_SEARCH_SCAN_UP));
                Assert.assertEquals(i, list.binarySearch(2 * i, Vect.BIN_SEARCH_SCAN_DOWN));
                Assert.assertEquals(-i - 2, list.binarySearch(2 * i + 1, Vect.BIN_SEARCH_SCAN_UP));
                Assert.assertEquals(-i - 2, list.binarySearch(2 * i + 1, Vect.BIN_SEARCH_SCAN_DOWN));
            }
        }
    }

    @Test
    public void testSearchWithDups() {
        try (DirectLongList list = new DirectLongList(256, MemoryTag.NATIVE_LONG_LIST)) {
            final int N = 100;
            // 0,0,0,2,2,2,4,4,4,6,6,6...
            for (int i = 0; i < N; i++) {
                list.add(2 * (i / 3));
            }
            // existing
            Assert.assertEquals(2, list.binarySearch(0, Vect.BIN_SEARCH_SCAN_DOWN));
            Assert.assertEquals(0, list.binarySearch(0, Vect.BIN_SEARCH_SCAN_UP));

            // non-existing
            Assert.assertEquals(3, -list.binarySearch(1, Vect.BIN_SEARCH_SCAN_DOWN) - 1);
            Assert.assertEquals(3, -list.binarySearch(1, Vect.BIN_SEARCH_SCAN_UP) - 1);
        }
    }

    @Test
    public void testSet() {
        try (DirectLongList list = new DirectLongList(32, MemoryTag.NATIVE_DEFAULT)) {
            final int N = 100;
            for (int i = 0; i < N; i++) {
                list.add(i);
            }
            Assert.assertEquals(128, list.getCapacity());
            Assert.assertEquals(N, list.size());
            for (long i = 0; i < list.size(); i++) {
                Assert.assertEquals(i, list.get(i));
            }

            for (int i = 0; i < N; i++) {
                list.set(i, N - i);
            }
            Assert.assertEquals(128, list.getCapacity());
            Assert.assertEquals(N, list.size());
            for (long i = 0; i < list.size(); i++) {
                Assert.assertEquals(N - i, list.get(i));
            }
        }
    }

    @Test
    public void testSetAtCapacity() throws Exception {
        assertMemoryLeak(() -> {
            try (DirectLongList list = new DirectLongList(1, MemoryTag.NATIVE_DEFAULT)) {
                list.set(0, 42);
                Assert.assertEquals(42, list.get(0));
                Assert.assertThrows(AssertionError.class, () -> list.set(list.getCapacity(), 43));
            }
        });
    }

    @Test
    public void testAddOnClosedList() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    DirectLongList list = new DirectLongList(4, MemoryTag.NATIVE_LONG_LIST, true);
                    DirectLongList empty = new DirectLongList(4, MemoryTag.NATIVE_LONG_LIST, true)
            ) {
                Assert.assertEquals(0, list.getCapacity());
                Assert.assertEquals(0, list.getAddress());

                // Adding an empty closed list to a closed list is a no-op.
                list.addAll(empty);
                Assert.assertEquals(0, list.getCapacity());
                Assert.assertEquals(0, list.size());

                // Calling add() on a closed list allocates initialCapacity on demand.
                for (int i = 0; i < 10; i++) {
                    list.add(i * 7L);
                }
                Assert.assertEquals(10, list.size());
                Assert.assertTrue(list.getCapacity() >= 10);
                for (int i = 0; i < 10; i++) {
                    Assert.assertEquals(i * 7L, list.get(i));
                }

                // Close and add again with initialCapacity == 0.
                try (DirectLongList zeroInit = new DirectLongList(0, MemoryTag.NATIVE_LONG_LIST, true)) {
                    zeroInit.add(99L);
                    Assert.assertEquals(1, zeroInit.size());
                    Assert.assertEquals(99L, zeroInit.get(0));
                }
            }
        });
    }

    @Test
    public void testResetCapacityDiscardsAndClears() throws Exception {
        assertMemoryLeak(() -> {
            try (DirectLongList list = new DirectLongList(8, MemoryTag.NATIVE_LONG_LIST)) {
                for (int i = 0; i < 32; i++) {
                    list.add(i);
                }
                Assert.assertEquals(32, list.getCapacity());
                Assert.assertEquals(32, list.size());

                list.resetCapacity();
                Assert.assertEquals(8, list.getCapacity());
                Assert.assertEquals(0, list.size());

                // Resetting again when already at initialCapacity still clears size.
                list.add(123L);
                Assert.assertEquals(1, list.size());
                list.resetCapacity();
                Assert.assertEquals(8, list.getCapacity());
                Assert.assertEquals(0, list.size());
            }

            try (DirectLongList zeroInit = new DirectLongList(0, MemoryTag.NATIVE_LONG_LIST, true)) {
                zeroInit.setCapacityDiscard(16);
                Assert.assertEquals(16, zeroInit.getCapacity());
                zeroInit.resetCapacity();
                Assert.assertEquals(0, zeroInit.getCapacity());
                Assert.assertEquals(0, zeroInit.getAddress());
                Assert.assertEquals(0, zeroInit.size());
            }
        });
    }

    @Test
    public void testSetCapacityDiscard() throws Exception {
        assertMemoryLeak(() -> {
            try (DirectLongList list = new DirectLongList(8, MemoryTag.NATIVE_LONG_LIST, true)) {
                // Allocate from closed state.
                list.setCapacityDiscard(16);
                Assert.assertEquals(16, list.getCapacity());
                Assert.assertEquals(0, list.size());
                for (int i = 0; i < 16; i++) {
                    list.add(i + 1L);
                }
                Assert.assertEquals(16, list.size());

                // Same capacity clears size without reallocating.
                final long addrBefore = list.getAddress();
                list.setCapacityDiscard(16);
                Assert.assertEquals(addrBefore, list.getAddress());
                Assert.assertEquals(16, list.getCapacity());
                Assert.assertEquals(0, list.size());

                // Grow and shrink discard existing contents and reset size to 0.
                list.add(42L);
                list.setCapacityDiscard(64);
                Assert.assertEquals(64, list.getCapacity());
                Assert.assertEquals(0, list.size());
                list.set(63, 777L);
                Assert.assertEquals(777L, list.get(63));

                list.setCapacityDiscard(4);
                Assert.assertEquals(4, list.getCapacity());
                Assert.assertEquals(0, list.size());
            }
        });
    }

    @Test
    public void testSetCapacityDiscardMemoryTrackerAndOom() throws Exception {
        assertMemoryLeak(() -> {
            // Limit fits 16 longs (128 bytes) but NOT 8 + 16 = 24 longs (192 bytes).
            // setCapacityDiscard frees old memory before allocating new memory, so growing
            // 8 -> 16 succeeds under a 128-byte limit, while growing 16 -> 32 fails cleanly
            // leaving address == 0 so close() does not double-free.
            final long limitBytes = 16 * Long.BYTES;
            try (
                    LimitedMemoryTracker tracker = new LimitedMemoryTracker(limitBytes);
                    DirectLongList list = new DirectLongList(8, MemoryTag.NATIVE_LONG_LIST, true)
            ) {
                list.setMemoryTracker(tracker);
                list.setCapacityDiscard(8);
                Assert.assertEquals(8 * Long.BYTES, tracker.getUsed());

                // Succeeds because old 64B is freed before new 128B is charged.
                list.setCapacityDiscard(16);
                Assert.assertEquals(16 * Long.BYTES, tracker.getUsed());
                Assert.assertEquals(16, list.getCapacity());

                // Exceeds 128B limit: throws and leaves list cleanly closed.
                try {
                    list.setCapacityDiscard(32);
                    Assert.fail("expected OOM");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                }
                Assert.assertEquals(0, tracker.getUsed());
                Assert.assertEquals(0, list.getAddress());
                Assert.assertEquals(0, list.getCapacity());
                Assert.assertEquals(0, list.size());
            }
        });
    }

    @Test
    public void testSetCapacityPreservesRawBufferWhenSizeZero() throws Exception {
        assertMemoryLeak(() -> {
            // Raw ring-buffer callers (such as HorizonTimestampIterator) write via set()
            // without advancing pos (size() == 0) and rely on setCapacity() preserving contents.
            try (DirectLongList list = new DirectLongList(4, MemoryTag.NATIVE_LONG_LIST)) {
                for (int i = 0; i < 4; i++) {
                    list.set(i, 100L + i);
                }
                Assert.assertEquals(0, list.size());
                list.setCapacity(8);
                Assert.assertEquals(8, list.getCapacity());
                Assert.assertEquals(0, list.size());
                for (int i = 0; i < 4; i++) {
                    Assert.assertEquals(100L + i, list.get(i));
                }
            }
        });
    }

    @Test
    public void testSetCapacityOnClosedList() throws Exception {
        assertMemoryLeak(() -> {
            try (DirectLongList list = new DirectLongList(0, MemoryTag.NATIVE_LONG_LIST, true)) {
                // List is closed (keepClosed=true), setCapacity should allocate memory
                list.setCapacity(10);
                list.clear();
                for (int i = 0; i < 10; i++) {
                    list.set(i, i * 2);
                }
                for (int i = 0; i < 10; i++) {
                    Assert.assertEquals(i * 2, list.get(i));
                }

                // Close and call setCapacity again - should re-allocate
                list.close();
                list.setCapacity(5);
                list.clear();
                for (int i = 0; i < 5; i++) {
                    list.set(i, i * 3);
                }
                for (int i = 0; i < 5; i++) {
                    Assert.assertEquals(i * 3, list.get(i));
                }
            }
        });
    }

    @Test
    public void testShrink() {
        try (DirectLongList list = new DirectLongList(32, MemoryTag.NATIVE_DEFAULT)) {
            final int N = 100;
            for (int i = 0; i < N; i++) {
                list.add(i);
            }
            Assert.assertEquals(128, list.getCapacity());
            Assert.assertEquals(N, list.size());
            for (long i = 0; i < list.size(); i++) {
                Assert.assertEquals(i, list.get(i));
            }

            list.shrink(N);
            Assert.assertEquals(N, list.getCapacity());
            Assert.assertEquals(N, list.size());

            list.shrink(16);
            Assert.assertEquals(16, list.getCapacity());
            Assert.assertEquals(16, list.size());
        }
    }

    @Test
    public void testToString() {
        try (DirectLongList list = new DirectLongList(1001, MemoryTag.NATIVE_LONG_LIST)) {
            final int N = 1000;
            for (int i = 0; i < N; i++) {
                list.add(i);
            }
            String str1 = list.toString();
            list.add(1001);
            String str2 = list.toString();

            Assert.assertEquals(str1.substring(0, str1.length() - 1) + ", .. ]", str2);
        }
    }

    // Fills a closed list one long at a time through ensureCapacity(), and another through add(): both must make the
    // same realloc() calls and reach the same capacity.
    private static void assertOneLongAtATimeGrowth(long initialCapacity, int count, long expectedReallocCount, long expectedCapacity) {
        try (
                DirectLongList ensured = new DirectLongList(initialCapacity, MemoryTag.NATIVE_LONG_LIST, true);
                DirectLongList added = new DirectLongList(initialCapacity, MemoryTag.NATIVE_LONG_LIST, true)
        ) {
            long reallocCount = Unsafe.getReallocCount();
            for (int i = 0; i < count; i++) {
                ensured.ensureCapacity(1);
                Unsafe.putLong(ensured.getAppendAddress(), i);
                ensured.skip(1);
            }
            Assert.assertEquals("ensureCapacity() from " + initialCapacity, expectedReallocCount, Unsafe.getReallocCount() - reallocCount);
            reallocCount = Unsafe.getReallocCount();
            for (int i = 0; i < count; i++) {
                added.add(i);
            }
            Assert.assertEquals("add() from " + initialCapacity, expectedReallocCount, Unsafe.getReallocCount() - reallocCount);
            Assert.assertEquals(expectedCapacity, ensured.getCapacity());
            Assert.assertEquals(expectedCapacity, added.getCapacity());
            Assert.assertEquals(count, ensured.size());
            Assert.assertEquals(count, added.size());
            for (int i = 0; i < count; i++) {
                Assert.assertEquals(i, ensured.get(i));
                Assert.assertEquals(i, added.get(i));
            }
        }
    }

    private void testBinarySearchFuzz0(int N, int skipRate, int dupeRate, int dupeCountBound) {
        final Rnd rnd = new Rnd();
        try (final DirectLongList list = new DirectLongList(N, MemoryTag.NATIVE_LONG_LIST)) {
            final IntList skipList = new IntList();
            for (int i = 0; i < N; i++) {
                // not skipping ?
                if (skipRate == 0 || rnd.nextInt(skipRate) != 0) {
                    list.add(i);
                    skipList.add(1);

                    boolean dupe = dupeRate > 0 && rnd.nextInt(dupeRate) == 0;
                    // duplicating value ?
                    if (dupe) {
                        int dupeCount = Math.abs(rnd.nextInt(dupeCountBound));
                        while (dupeCount-- > 0) {
                            list.add(i);
                        }
                    }
                } else {
                    skipList.add(0);
                }
            }

            // test scan UP
            final long M = list.size();

            for (int i = 0; i < N; i++) {
                long pos = list.binarySearch(i, Vect.BIN_SEARCH_SCAN_UP);
                int skip = skipList.getQuick(i);

                // the value was skipped
                if (skip == 0) {
                    Assert.assertTrue(pos < 0);

                    pos = -pos - 1;
                    if (pos > 0) {
                        Assert.assertTrue(list.get(pos - 1) < i);
                    }

                    if (pos < M) {
                        Assert.assertTrue(list.get(pos) > i);
                    }
                } else {
                    Assert.assertTrue(pos > -1);
                    if (pos > 0) {
                        Assert.assertTrue(list.get(pos - 1) < i);
                    }
                    Assert.assertEquals(list.get(pos), i);
                }
            }

            for (int i = 0; i < N; i++) {
                long pos = list.binarySearch(i, Vect.BIN_SEARCH_SCAN_DOWN);
                int skip = skipList.getQuick(i);

                // the value was skipped
                if (skip == 0) {
                    Assert.assertTrue(pos < 0);

                    pos = -pos - 1;

                    if (pos > 0) {
                        Assert.assertTrue(list.get(pos - 1) < i);
                    }

                    if (pos < M) {
                        Assert.assertTrue(list.get(pos) > i);
                    }
                } else {
                    Assert.assertTrue(pos > -1);
                    Assert.assertEquals(list.get(pos), i);
                    if (pos + 1 < M) {
                        Assert.assertTrue(list.get(pos + 1) > i);
                    }
                }
            }

            // search max value (greater than anything in the list)

            long pos = list.binarySearch(N, Vect.BIN_SEARCH_SCAN_UP);
            Assert.assertTrue(pos < 0);

            pos = -pos - 1;
            Assert.assertEquals(pos, list.size());

            // search min value (less than anything in the list)

            pos = list.binarySearch(-1, Vect.BIN_SEARCH_SCAN_UP);
            Assert.assertTrue(pos < 0);

            pos = -pos - 1;
            Assert.assertEquals(0, pos);
        }
    }
}
