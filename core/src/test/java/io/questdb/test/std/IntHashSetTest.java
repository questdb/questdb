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
import io.questdb.std.Rnd;
import org.junit.Assert;
import org.junit.Test;

public class IntHashSetTest {

    @Test
    public void testBasicOperations() {
        Rnd rnd = new Rnd();
        IntHashSet set = new IntHashSet();
        final int N = 1000;

        for (int i = 0; i < N; i++) {
            set.add(rnd.nextPositiveInt());
        }

        Assert.assertEquals(N, set.size());

        rnd.reset();

        for (int i = 0; i < N; i++) {
            Assert.assertTrue(set.keyIndex(rnd.nextPositiveInt()) < 0);
        }

        rnd.reset();

        for (int i = 0; i < N; i++) {
            Assert.assertEquals(rnd.nextPositiveInt(), set.get(i));
        }

        rnd.reset();

        for (int i = 0; i < N; i++) {
            Assert.assertTrue(set.contains(rnd.nextPositiveInt()));
        }
    }

    @Test
    public void testClearAndTrim() {
        final IntHashSet set = new IntHashSet(16);
        for (int i = 0; i < 1_000; i++) {
            set.add(i);
        }
        final int capacity = set.capacity();
        Assert.assertTrue(capacity >= 1_000);
        set.clearAndTrim(capacity);
        Assert.assertEquals(0, set.size());
        Assert.assertEquals(capacity, set.capacity());
        Assert.assertTrue(set.excludes(5));
        for (int i = 0; i < 1_000; i++) {
            set.add(i);
        }
        set.clearAndTrim(capacity - 1);
        Assert.assertEquals(0, set.size());
        Assert.assertEquals(16, set.capacity());
        for (int i = 0; i < 1_000; i++) {
            Assert.assertTrue(set.excludes(i));
        }
        for (int i = 0; i < 100; i++) {
            Assert.assertTrue(set.add(i * 3));
        }
        Assert.assertEquals(100, set.size());
        Assert.assertEquals(297, set.get(99));
        Assert.assertTrue(set.contains(150));
        Assert.assertFalse(set.contains(151));
    }

    @Test
    public void testClearAfterRemovingEveryKey() {
        final IntHashSet set = new IntHashSet();
        Assert.assertTrue(set.excludes(0));
        for (int i = 0; i < 100; i++) {
            Assert.assertTrue(set.add(i));
        }
        for (int i = 0; i < 100; i++) {
            Assert.assertTrue(set.remove(i) > -1);
        }
        set.clear();
        Assert.assertEquals(0, set.size());
        for (int i = 0; i < 100; i++) {
            Assert.assertTrue(set.excludes(i));
        }
        Assert.assertTrue(set.add(7));
        Assert.assertEquals(1, set.size());
        Assert.assertEquals(7, set.get(0));
        set.clear();
        Assert.assertEquals(0, set.size());
        Assert.assertTrue(set.excludes(7));
    }

    @Test
    public void testRemove() {
        Rnd rnd = new Rnd();
        IntHashSet set = new IntHashSet();
        final int N = 1000;
        for (int i = 0; i < N; i++) {
            Assert.assertTrue(set.add(rnd.nextPositiveInt()));
        }
        Assert.assertEquals(N, set.size());

        rnd.reset();

        // assert that set contains the values we just added
        for (int i = 0; i < N; i++) {
            Assert.assertTrue(set.contains(rnd.nextPositiveInt()));
        }

        Rnd rnd2 = new Rnd();

        rnd.reset();

        // remove some keys and assert that the size() complies
        int removed = 0;
        for (int i = 0; i < N; i++) {
            int n = rnd.nextPositiveInt();
            if (rnd2.nextPositiveInt() % 16 == 0) {
                Assert.assertTrue(set.remove(n) > -1);
                removed++;
                Assert.assertEquals(N - removed, set.size());
            }
        }

        // if we didn't remove anything test has no value
        Assert.assertTrue(removed > 0);

        rnd2.reset();
        rnd.reset();

        // assert that keys we didn't remove are still there and
        // keys we removed are not
        for (int i = 0; i < N; i++) {
            int n = rnd.nextPositiveInt();
            if (rnd2.nextPositiveInt() % 16 == 0) {
                Assert.assertFalse(set.contains(n));
            } else {
                Assert.assertTrue(set.contains(n));
            }
        }
    }

    @Test
    public void testSlotCountIsTheKeyTableLength() {
        // A new set holds 16 keys at a load factor of 0.4 in ceilPow2(16 / 0.4) = 64 slots.
        // The 16th key doubles its capacity to 32 keys, in ceilPow2(32 / 0.4) = 128 slots.
        final IntHashSet set = new IntHashSet();
        Assert.assertEquals(64, set.getSlotCount());
        for (int key = 0; key < 15; key++) {
            Assert.assertTrue(set.add(key));
        }
        Assert.assertEquals(64, set.getSlotCount());
        Assert.assertTrue(set.add(15));
        Assert.assertEquals(128, set.getSlotCount());
        // A clear keeps the table the set grew.
        set.clear();
        Assert.assertEquals(128, set.getSlotCount());
    }

    @Test
    public void testTakePeakSize() {
        final IntHashSet set = new IntHashSet();
        Assert.assertEquals(0, set.takePeakSize());
        for (int i = 0; i < 10; i++) {
            set.add(i);
        }
        Assert.assertEquals(10, set.takePeakSize());
        set.clear();
        Assert.assertEquals(10, set.takePeakSize());
        Assert.assertEquals(0, set.takePeakSize());

        for (int i = 0; i < 9; i++) {
            set.add(i);
        }
        set.remove(3);
        Assert.assertEquals(9, set.takePeakSize());
        Assert.assertEquals(8, set.takePeakSize());
        set.restoreInitialCapacity();
        Assert.assertEquals(8, set.takePeakSize());
        Assert.assertEquals(0, set.takePeakSize());
    }
}
