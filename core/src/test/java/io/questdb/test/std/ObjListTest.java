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

import io.questdb.std.ObjList;
import org.junit.Assert;
import org.junit.Test;

/**
 *
 */
public class ObjListTest {

    @Test
    public void testClearAndTrim() {
        final ObjList<Object> list = new ObjList<>(4);
        final int initialCapacity = list.capacity();
        final Object value = new Object();
        for (int i = 0; i < 1_000; i++) {
            list.add(value);
        }
        final int capacity = list.capacity();
        list.clearAndTrim(capacity);
        Assert.assertEquals(0, list.size());
        Assert.assertEquals(capacity, list.capacity());
        Assert.assertTrue(list.hasOnlyNullsBeyondSizeForTesting());
        for (int i = 0; i < 1_000; i++) {
            list.add(value);
        }
        list.clearAndTrim(capacity - 1);
        Assert.assertEquals(0, list.size());
        Assert.assertEquals(initialCapacity, list.capacity());
        Assert.assertTrue(list.hasOnlyNullsBeyondSizeForTesting());
        list.add(value);
        list.add(null);
        Assert.assertEquals(2, list.size());
        Assert.assertSame(value, list.getQuick(0));
        Assert.assertNull(list.getQuick(1));
    }

    @Test
    public void testClearCostFollowsSlotsInUse() {
        final ObjList<Object> list = new ObjList<>(1_000_000);
        final Object value = new Object();
        final long start = System.nanoTime();
        for (int i = 0; i < 20_000; i++) {
            list.add(value);
            list.clear();
        }
        final long elapsedMillis = (System.nanoTime() - start) / 1_000_000;
        Assert.assertTrue("clear() must not wipe unused capacity", elapsedMillis < 500);
    }

    @Test
    public void testClearReleasesSlotsPastSize() {
        final Object value = new Object();
        final ObjList<Object> shrunk = new ObjList<>();
        for (int i = 0; i < 32; i++) {
            shrunk.add(value);
        }
        shrunk.setPos(4);
        shrunk.clear();
        Assert.assertTrue("slots past a shrunk size must be cleared", shrunk.hasOnlyNullsBeyondSizeForTesting());
        shrunk.setPos(32);
        for (int i = 0; i < 32; i++) {
            Assert.assertNull(shrunk.getQuick(i));
        }

        final ObjList<Object> setPastSize = new ObjList<>();
        setPastSize.add(value);
        setPastSize.set(12, value);
        setPastSize.set(5, 10, value);
        setPastSize.clear();
        Assert.assertTrue("slots set past the size must be cleared", setPastSize.hasOnlyNullsBeyondSizeForTesting());

        final ObjList<Object> setAll = new ObjList<>();
        setAll.setAll(2, value);
        setAll.clear();
        Assert.assertTrue("slots setAll() filled past the size must be cleared", setAll.hasOnlyNullsBeyondSizeForTesting());
    }

    @Test
    public void testContains() {
        Assert.assertTrue(list("a", "b", "c").contains("a"));
        Assert.assertTrue(list("a", "b", "c").contains("b"));
        Assert.assertTrue(list("a", "b", "c").contains("c"));
        Assert.assertTrue(list("a", "b", "c", null).contains(null));
        Assert.assertTrue(list("a", "b", "c", "").contains(""));

        Assert.assertFalse(list().contains("a"));
        Assert.assertFalse(list().contains(null));
        Assert.assertFalse(list().contains(""));
        Assert.assertFalse(list("a", "b", "c").contains("d"));
        Assert.assertFalse(list("a", "b", "c").contains(""));
        Assert.assertFalse(list("a", "b", "c").contains(null));
    }

    @Test
    public void testEquals() {
        Assert.assertEquals(list("a"), list("a"));
        Assert.assertEquals(list("a", null, "b"), list("a", null, "b"));
        Assert.assertEquals(list("a", "b", "c"), list("a", "b", "c"));

        Assert.assertEquals(list(), list());

        Assert.assertNotEquals(list("a"), list("b"));
        Assert.assertNotEquals(list("a"), list("a", "b"));
        Assert.assertNotEquals(list("a", null), list("a", "b"));
        Assert.assertNotEquals(list("a"), list());
    }

    @Test
    public void testRemoveFromTo() {
        Assert.assertEquals(list("a"), remove(list("a", "b", "c"), 1, 2));
        Assert.assertEquals(list("a", "c"), remove(list("a", "b", "c"), 1, 1));
        Assert.assertEquals(list("b", "c"), remove(list("a", "b", "c"), 0, 0));
        Assert.assertEquals(list("c"), remove(list("a", "b", "c"), 0, 1));
        Assert.assertEquals(list(), remove(list("a", "b", "c"), 0, 2));

        Assert.assertEquals(list(), remove(list("a", "b", "c"), 0, 20));
        Assert.assertEquals(list(), remove(list("a", "b", "c"), 4, 10));
    }

    @Test
    public void testRemoveFromToClearsRemovedBackingSlots() {
        final ObjList<Object> list = new ObjList<>();
        for (int i = 0; i < 32; i++) {
            list.add(new Object());
        }

        list.remove(16, list.size() - 1);

        Assert.assertEquals(16, list.size());
        Assert.assertTrue("removed backing slots must be cleared", list.hasOnlyNullsBeyondSizeForTesting());
    }

    @Test
    public void testRestoreInitialCapacity() {
        final Object value = new Object();
        final ObjList<Object> copied = new ObjList<>();
        for (int i = 0; i < 20; i++) {
            copied.add(value);
        }
        assertRestoresInitialCapacity(new ObjList<>(), 16);
        assertRestoresInitialCapacity(new ObjList<>(0), 0);
        assertRestoresInitialCapacity(new ObjList<>(1), 16);
        assertRestoresInitialCapacity(new ObjList<>(40), 40);
        assertRestoresInitialCapacity(new ObjList<>(copied), 20);
        assertRestoresInitialCapacity(new ObjList<>(value, value), 16);
    }

    @Test
    public void testTakePeakSize() {
        final ObjList<String> list = new ObjList<>();
        Assert.assertEquals(0, list.takePeakSize());
        addValues(list, 10);
        Assert.assertEquals(10, list.takePeakSize());
        list.clear();
        Assert.assertEquals(10, list.takePeakSize());
        Assert.assertEquals(0, list.takePeakSize());

        addValues(list, 9);
        Assert.assertEquals("8", list.popLast());
        Assert.assertEquals(9, list.takePeakSize());
        list.remove(0);
        Assert.assertEquals(8, list.takePeakSize());
        Assert.assertEquals(2, list.remove("3"));
        Assert.assertEquals(7, list.takePeakSize());
        list.remove(0, 1);
        Assert.assertEquals(6, list.takePeakSize());
        list.setPos(1);
        Assert.assertEquals(4, list.takePeakSize());
        Assert.assertEquals(1, list.takePeakSize());

        addValues(list, 5);
        list.setAll(2, null);
        Assert.assertEquals(6, list.takePeakSize());
        Assert.assertEquals(2, list.takePeakSize());

        addValues(list, 3);
        list.restoreInitialCapacity();
        Assert.assertEquals(5, list.takePeakSize());
        Assert.assertEquals(0, list.takePeakSize());
    }

    @Test
    public void testZeroCapacityBulkGrowth() {
        final ObjList<String> inserted = new ObjList<>(0);
        inserted.insert(0, 2, "a");
        Assert.assertEquals(list("a", "a"), inserted);

        final ObjList<String> copied = new ObjList<>(0);
        copied.addAll(inserted);
        copied.extendAndSet(3, "b");
        Assert.assertEquals(list("a", "a", null, "b"), copied);

        final ObjList<String> positioned = new ObjList<>(0);
        positioned.setPos(2);
        positioned.setQuick(1, "c");
        Assert.assertEquals(list(null, "c"), positioned);
    }

    @Test
    public void testZeroCapacityGrowthAndReuse() {
        final ObjList<String> first = new ObjList<>(0);
        final ObjList<String> second = new ObjList<>(0);
        first.clear();
        Assert.assertNull(first.getLast());
        for (int i = 0; i < 64; i++) {
            first.add(Integer.toString(i));
        }
        second.add("other");
        Assert.assertEquals(64, first.size());
        for (int i = 0; i < first.size(); i++) {
            Assert.assertEquals(Integer.toString(i), first.getQuick(i));
        }
        first.clear();
        first.add("reused");
        Assert.assertEquals(list("reused"), first);
        Assert.assertEquals(list("other"), second);
    }

    private static void addValues(ObjList<String> list, int count) {
        for (int i = 0; i < count; i++) {
            list.add(Integer.toString(i));
        }
    }

    private static void assertRestoresInitialCapacity(ObjList<Object> list, int initialCapacity) {
        final Object value = new Object();
        Assert.assertEquals(initialCapacity, list.capacity());
        for (int i = 0; i < 1_000; i++) {
            list.add(value);
        }
        Assert.assertTrue(list.capacity() >= 1_000);
        list.restoreInitialCapacity();
        Assert.assertEquals(0, list.size());
        Assert.assertEquals(initialCapacity, list.capacity());
        Assert.assertTrue(list.hasOnlyNullsBeyondSizeForTesting());
        list.add(value);
        list.add(null);
        list.add(value);
        Assert.assertEquals(3, list.size());
        Assert.assertSame(value, list.getQuick(0));
        Assert.assertNull(list.getQuick(1));
        Assert.assertSame(value, list.getQuick(2));
    }

    private static <T> ObjList<T> remove(ObjList<T> o, int from, int to) {
        o.remove(from, to);
        return o;
    }

    private ObjList<String> list(String... values) {
        ObjList<String> result = new ObjList<>();
        for (String value : values) {
            result.add(value);
        }
        return result;
    }
}
