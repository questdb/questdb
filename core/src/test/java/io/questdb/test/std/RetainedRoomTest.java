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

import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongGroupSort;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.RetainedCapacity;
import io.questdb.std.RetainedRoom;
import io.questdb.std.Trimmable;
import io.questdb.std.str.StringSink;
import org.junit.Assert;
import org.junit.Test;

public class RetainedRoomTest {

    @Test
    public void testEndUseMaxCapacityDoublesRecentPeak() {
        final RetainedCapacity retainedCapacity = new RetainedCapacity(512);
        Assert.assertEquals(512, retainedCapacity.endUseMaxCapacity(0));
        Assert.assertEquals(512, retainedCapacity.endUseMaxCapacity(256));
        Assert.assertEquals(514, retainedCapacity.endUseMaxCapacity(257));
        Assert.assertEquals(1_024, retainedCapacity.endUseMaxCapacity(512));
        Assert.assertEquals(1_024, retainedCapacity.endUseMaxCapacity(1));
        Assert.assertEquals(Integer.MAX_VALUE - 1, retainedCapacity.endUseMaxCapacity(Integer.MAX_VALUE / 2));
        Assert.assertEquals(Integer.MAX_VALUE, retainedCapacity.endUseMaxCapacity(Integer.MAX_VALUE / 2 + 1));
        Assert.assertEquals(Integer.MAX_VALUE, retainedCapacity.endUseMaxCapacity(Integer.MAX_VALUE));
        Assert.assertEquals(Integer.MAX_VALUE, retainedCapacity.endUse(0));
    }

    @Test
    public void testKeepsRoomOfHashSetFilledToFloor() {
        final IntHashSet set = new IntHashSet();
        final int floor = set.capacity();
        assertKeepsRoomOfRecurringUse(set, 2 * floor, () -> {
            for (int i = 0; i < floor; i++) {
                set.add(i);
            }
        });
    }

    @Test
    public void testKeepsRoomOfRecurringUseThatEmptiesCollection() {
        final IntList ints = new IntList();
        assertKeepsRoomOfRecurringUse(ints, 1_024, () -> {
            for (int i = 0; i < 1_000; i++) {
                ints.add(i);
            }
            ints.setPos(0);
        });
        final LongList longs = new LongList();
        assertKeepsRoomOfRecurringUse(longs, 1_024, () -> {
            for (int i = 0; i < 1_000; i++) {
                longs.add(i);
            }
            longs.clear();
        });
        final ObjList<String> objects = new ObjList<>();
        assertKeepsRoomOfRecurringUse(objects, 1_024, () -> {
            for (int i = 0; i < 1_000; i++) {
                objects.add("v");
            }
            while (objects.size() > 0) {
                objects.popLast();
            }
        });
        final ObjObjHashMap<Integer, String> map = new ObjObjHashMap<>();
        assertKeepsRoomOfRecurringUse(map, 1_024, () -> {
            for (int i = 0; i < 1_000; i++) {
                map.put(i, "v");
            }
            map.clear();
        });
        final StringSink sink = new StringSink();
        assertKeepsRoomOfRecurringUse(sink, 1_024, () -> {
            for (int i = 0; i < 1_000; i++) {
                sink.put('v');
            }
            sink.clear();
        });
    }

    @Test
    public void testKeepsRoomOfSortStack() {
        final IntList ints = new IntList();
        assertKeepsRoomOfRecurringUse(ints, 5 + 64, () -> {
            for (int i = 5; i > 0; i--) {
                ints.add(i);
            }
            ints.sortGroups(1);
        });
        final LongList longs = new LongList();
        assertKeepsRoomOfRecurringUse(longs, 5 + 128, () -> {
            for (int i = 5; i > 0; i--) {
                longs.add(i);
            }
            LongGroupSort.quickSort(1, longs, 0, longs.size());
        });
    }

    @Test
    public void testTrimsRoomNoRecentUseNeeded() {
        final IntList list = new IntList();
        final int initialCapacity = list.capacity();
        final RetainedRoom room = new RetainedRoom(initialCapacity);
        for (int i = 0; i < 1_000; i++) {
            list.add(i);
        }
        final int capacity = list.capacity();
        room.clearAndTrim(list);
        Assert.assertEquals(0, list.size());
        Assert.assertEquals(capacity, list.capacity());
        for (int use = 2; use < RetainedCapacity.USES_TO_FLOOR; use++) {
            list.add(use);
            room.clearAndTrim(list);
            Assert.assertEquals("use " + use, capacity, list.capacity());
        }
        list.add(1);
        room.clearAndTrim(list);
        Assert.assertEquals(0, list.size());
        Assert.assertEquals(initialCapacity, list.capacity());
    }

    private static void assertKeepsRoomOfRecurringUse(Trimmable collection, int capacity, Runnable use) {
        final RetainedRoom room = new RetainedRoom(collection.capacity());
        for (int i = 0, n = 3 * RetainedCapacity.WINDOW_USES; i < n; i++) {
            use.run();
            Assert.assertEquals("use " + i, capacity, collection.capacity());
            room.clearAndTrim(collection);
            Assert.assertEquals("use " + i, capacity, collection.capacity());
        }
    }
}
