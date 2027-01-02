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
import io.questdb.std.DirectIntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.test.tools.LimitedMemoryTracker;
import org.junit.Assert;
import org.junit.Test;

public class DirectIntListTest {
    private static final Log LOG = LogFactory.getLog(DirectIntListTest.class);

    @Test
    public void testAddAll() {
        try (
                DirectIntList list = new DirectIntList(256, MemoryTag.NATIVE_DEFAULT);
                DirectIntList list2 = new DirectIntList(256, MemoryTag.NATIVE_DEFAULT)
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
                DirectIntList list = new DirectIntList(128, MemoryTag.NATIVE_DEFAULT);
                DirectIntList list2 = new DirectIntList(128, MemoryTag.NATIVE_DEFAULT)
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
    public void testCapacityAndSize() {
        // use logger so that static memory allocation happens before our control measurement
        LOG.info().$("testCapacityAndSize").$();
        long expected = Unsafe.getMemUsed();
        try (DirectIntList list = new DirectIntList(1024, MemoryTag.NATIVE_DEFAULT)) {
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
            for (int i = 0; i < list.getCapacity(); i++) {
                list.add(i);
            }
            for (long i = 0; i < list.size(); i++) {
                Assert.assertEquals(i, list.get(i));
            }
            list.clear(0);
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
    public void testEnsureCapacity() {
        try (DirectIntList list = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true)) {
            // a closed list allocates the room asked for
            list.ensureCapacity(1_000);
            Assert.assertEquals(1_000, list.getCapacity());
            for (int i = 0; i < 1_000; i++) {
                list.add(i);
            }
            Assert.assertEquals(1_000, list.getCapacity());
            // room that is left asks for nothing, and none asked for grows nothing
            list.removeLast();
            list.ensureCapacity(1);
            list.ensureCapacity(0);
            Assert.assertEquals(1_000, list.getCapacity());
            // a full list grows to twice its capacity, or to its capacity and the room asked for where that is more, as
            // a DirectLongList does
            list.add(999);
            list.ensureCapacity(10);
            Assert.assertEquals(2_000, list.getCapacity());
            list.ensureCapacity(3_000);
            Assert.assertEquals(5_000, list.getCapacity());
            Assert.assertEquals(1_000, list.size());
            for (int i = 0; i < 1_000; i++) {
                Assert.assertEquals(i, list.get(i));
            }
        }
    }

    @Test
    public void testMemoryTracker() {
        final long tagBaseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER);
        try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(64L);
             DirectIntList list = new DirectIntList(16, MemoryTag.NATIVE_INDEX_READER, true)) {
            list.setMemoryTracker(tracker);
            Assert.assertEquals(0, tracker.getUsed());

            list.reopen();
            Assert.assertEquals(64L, tracker.getUsed());
            Assert.assertEquals(tagBaseline + 64L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));

            for (int i = 0; i < 16; i++) {
                list.add(i);
            }
            Assert.assertEquals(64L, tracker.getUsed());

            // 17th element needs 128 bytes, which exceeds the 64-byte limit.
            try {
                list.add(16);
                Assert.fail("expected OOM from memory tracker");
            } catch (CairoException e) {
                Assert.assertTrue(e.isOutOfMemory());
            }
            // Previous allocation stays intact and tracked until close.
            Assert.assertEquals(16, list.size());
            Assert.assertEquals(64L, tracker.getUsed());

            // Lifting the limit allows growth.
            tracker.setLimit(256L);
            list.add(16);
            Assert.assertEquals(17, list.size());
            Assert.assertEquals(128L, tracker.getUsed());
            for (int i = 0; i < 17; i++) {
                Assert.assertEquals(i, list.get(i));
            }

            list.close();
            list.setMemoryTracker(null);
            Assert.assertEquals(0, tracker.getUsed());
            Assert.assertEquals(tagBaseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));
        }
    }

    @Test
    public void testRemoveLast() {
        try (DirectIntList list = new DirectIntList(32, MemoryTag.NATIVE_DEFAULT)) {
            final int N = 100;
            for (int i = 0; i < N; i++) {
                list.add(i);
            }
            Assert.assertEquals(128, list.getCapacity());
            Assert.assertEquals(N, list.size());
            for (long i = 0; i < list.size(); i++) {
                list.removeLast();
                Assert.assertEquals(128, list.getCapacity());
                Assert.assertEquals(N - i - 1, list.size());
            }
        }
    }

    @Test
    public void testResizeMemLeak() {
        // use logger so that static memory allocation happens before our control measurement
        LOG.info().$("testResizeMemLeak").$();
        long expected = Unsafe.getMemUsed();
        try (DirectIntList list = new DirectIntList(1024, MemoryTag.NATIVE_DEFAULT)) {
            for (int i = 0; i < 1_000_000; i++) {
                list.add(i);
            }
        }
        Assert.assertEquals(expected, Unsafe.getMemUsed());
    }

    @Test
    public void testSet() {
        try (DirectIntList list = new DirectIntList(32, MemoryTag.NATIVE_DEFAULT)) {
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
    public void testSetCapacityOnClosedList() {
        try (DirectIntList list = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true)) {
            // List is closed (keepClosed=true), setCapacity should allocate memory
            list.setCapacity(10);
            list.clear();
            for (int i = 0; i < 10; i++) {
                list.add(i * 2);
            }
            for (int i = 0; i < 10; i++) {
                Assert.assertEquals(i * 2, list.get(i));
            }

            // Close and call setCapacity again - should re-allocate
            list.close();
            list.setCapacity(5);
            list.clear();
            for (int i = 0; i < 5; i++) {
                list.add(i * 3);
            }
            for (int i = 0; i < 5; i++) {
                Assert.assertEquals(i * 3, list.get(i));
            }
        }
    }

    @Test
    public void testShrink() {
        try (DirectIntList list = new DirectIntList(32, MemoryTag.NATIVE_DEFAULT)) {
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
        try (DirectIntList list = new DirectIntList(1001, MemoryTag.NATIVE_DEFAULT)) {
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

    @Test
    public void testZeroCapacity() {
        try (DirectIntList list = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT)) {
            list.add(42);
            Assert.assertEquals(42, list.get(0));
            Assert.assertEquals(2, list.getCapacity());  // allocating the first elem gave us cap for two.
            Assert.assertEquals(1, list.size());
            list.add(43);
            Assert.assertEquals(43, list.get(1));
            Assert.assertEquals(2, list.getCapacity());  // still fits.
            Assert.assertEquals(2, list.size());
            list.resetCapacity();
            Assert.assertEquals(0, list.getCapacity());
            list.add(1);
            list.add(2);
            list.add(3);
            list.add(4);
            Assert.assertEquals(4, list.getCapacity());
            Assert.assertEquals(4, list.size());
        }
    }
}
