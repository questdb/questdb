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


import io.questdb.std.CharSequenceLongHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import org.junit.Assert;
import org.junit.Test;

public class CharSequenceLongHashMapTest {

    @Test
    public void testAll() {
        Rnd rnd = new Rnd();
        // populate map
        CharSequenceLongHashMap map = new CharSequenceLongHashMap();
        final int N = 1000;
        for (int i = 0; i < N; i++) {
            CharSequence cs = rnd.nextChars(15);
            boolean b = map.put(cs, rnd.nextLong());
            Assert.assertTrue(b);
        }
        Assert.assertEquals(N, map.size());

        rnd.reset();

        // assert that map contains the values we just added
        for (int i = 0; i < N; i++) {
            CharSequence cs = rnd.nextChars(15);
            Assert.assertFalse(map.excludes(cs));
            Assert.assertEquals(rnd.nextLong(), map.get(cs));
        }

        Rnd rnd2 = new Rnd();

        rnd.reset();

        // remove some keys and assert that the size() complies
        int removed = 0;
        for (int i = 0; i < N; i++) {
            CharSequence cs = rnd.nextChars(15);
            rnd.nextLong();
            if (rnd2.nextPositiveInt() % 16 == 0) {
                Assert.assertTrue(map.remove(cs) > -1);
                removed++;
                Assert.assertEquals(N - removed, map.size());
            }
        }

        // if we didn't remove anything test has no value
        Assert.assertTrue(removed > 0);

        rnd2.reset();
        rnd.reset();

        Rnd rnd3 = new Rnd();

        // assert that keys we didn't remove are still there and
        // keys we removed are not
        for (int i = 0; i < N; i++) {
            CharSequence cs = rnd.nextChars(15);
            long value = rnd.nextLong();
            if (rnd2.nextPositiveInt() % 16 == 0) {
                Assert.assertTrue(map.excludes(cs));
            } else {
                Assert.assertFalse(map.excludes(cs));
                int index = map.keyIndex(cs);
                Assert.assertEquals(value, map.valueAt(index));
                // update value
                map.putAt(index, cs, rnd3.nextLong());
            }
        }

        rnd.reset();
        rnd2.reset();
        rnd3.reset();

        // increment values
        for (int i = 0; i < N; i++) {
            CharSequence cs = rnd.nextChars(15);
            rnd.nextLong();
            if (rnd2.nextPositiveInt() % 16 != 0) {
                map.inc(cs);
                int index = map.keyIndex(cs);
                Assert.assertTrue(index < 0);
                Assert.assertEquals(rnd3.nextLong() + 1, map.valueAt(index));
            } else {
                map.inc(cs);
                int index = map.keyIndex(cs);
                Assert.assertTrue(index < 0);
                Assert.assertEquals(1, map.valueAt(index));
            }
        }

        // put all values into another map

        CharSequenceLongHashMap map2 = new CharSequenceLongHashMap();
        map2.putAll(map);

        // assert values
        rnd.reset();
        rnd2.reset();
        rnd3.reset();
        for (int i = 0; i < N; i++) {
            CharSequence cs = rnd.nextChars(15);
            rnd.nextLong();
            if (rnd2.nextPositiveInt() % 16 != 0) {
                int index = map2.keyIndex(cs);
                Assert.assertTrue(index < 0);
                Assert.assertEquals(rnd3.nextLong() + 1, map2.valueAt(index));
            } else {
                int index = map2.keyIndex(cs);
                Assert.assertTrue(index < 0);
                Assert.assertEquals(1, map2.valueAt(index));
            }
        }

        // re-populate map
        rnd.reset();
        for (int i = 0; i < N; i++) {
            CharSequence cs = rnd.nextChars(15);
            map.put(cs, rnd.nextLong());
        }

        // remove some keys again
        rnd.reset();
        rnd2.reset();
        removed = 0;
        for (int i = 0; i < N; i++) {
            CharSequence cs = rnd.nextChars(15);
            rnd.nextLong();
            if (rnd2.nextPositiveInt() % 4 == 0) {
                map.remove(cs);
                removed++;
                Assert.assertEquals(N - removed, map.size());
            }
        }

        // assert
        rnd.reset();
        rnd2.reset();
        rnd3.reset();

        for (int i = 0; i < N; i++) {
            CharSequence cs = rnd.nextChars(15);
            rnd.nextLong();
            map.putIfAbsent(cs, rnd3.nextLong());
        }

        // assert
        rnd.reset();
        rnd2.reset();
        rnd3.reset();
        for (int i = 0; i < N; i++) {
            CharSequence cs = rnd.nextChars(15);
            long value1 = rnd.nextLong();
            long value2 = rnd3.nextLong();
            if (rnd2.nextPositiveInt() % 4 == 0) {
                Assert.assertEquals(value2, map.get(cs));
            } else {
                Assert.assertEquals(value1, map.get(cs));
            }
        }
    }

    @Test
    public void testContains() {
        CharSequenceLongHashMap map = new CharSequenceLongHashMap();
        Rnd rnd = new Rnd();
        final int N = 1000;

        for (int i = 0; i < N; i++) {
            String s = rnd.nextString(10).substring(1, 9);
            map.put(s, i);
        }

        final ObjList<CharSequence> keys = map.keys();
        for (int i = 0; i < keys.size(); i++) {
            Assert.assertTrue(map.contains(keys.get(i)));
        }
    }

    @Test
    public void testPartialLookup() {
        CharSequenceLongHashMap map = new CharSequenceLongHashMap();
        Rnd rnd = new Rnd();
        final int N = 1000;

        for (int i = 0; i < N; i++) {
            String s = rnd.nextString(10).substring(1, 9);
            map.put(s, i);
        }

        rnd.reset();

        for (int i = 0; i < N; i++) {
            CharSequence cs = rnd.nextString(10);
            int index = map.keyIndex(cs, 1, 9);
            Assert.assertEquals(i, map.valueAt(index));
        }

        rnd.reset();
        for (int i = 0; i < N; i++) {
            CharSequence cs = rnd.nextString(10);
            Assert.assertFalse(map.excludes(cs, 1, 9));
        }
    }

    @Test
    public void testRemoveAtQuick() {
        CharSequenceLongHashMap map = new CharSequenceLongHashMap();
        map.put("a", 1L);
        map.put("b", 2L);
        map.put("c", 3L);
        map.put("d", 4L);
        map.put("e", 5L);

        // Non-negative keyIndex (absent key, including the 0 boundary) is a no-op matching removeAt().
        int missingIdx = map.keyIndex("missing");
        Assert.assertTrue(missingIdx > 0);
        map.removeAtQuick(missingIdx, 0);
        Assert.assertEquals(0, map.keyIndex(""));
        map.removeAtQuick(0, 0);
        Assert.assertEquals(5, map.size());
        Assert.assertEquals(5, map.keys().size());

        // Remove middle key ("b" at index 1): swaps tail "e" into index 1.
        map.removeAtQuick(map.keyIndex("b"), 1);
        Assert.assertEquals(4, map.size());
        Assert.assertEquals(4, map.keys().size());
        Assert.assertEquals(CharSequenceLongHashMap.NO_ENTRY_VALUE, map.get("b"));
        Assert.assertEquals("a", map.keys().getQuick(0));
        Assert.assertEquals("e", map.keys().getQuick(1));
        Assert.assertEquals("c", map.keys().getQuick(2));
        Assert.assertEquals("d", map.keys().getQuick(3));
        Assert.assertEquals(5L, map.get("e"));
        Assert.assertTrue(map.keys().hasOnlyNullsBeyondSizeForTesting());

        // Remove tail key ("d" at index 3): popLast() alone without swap.
        map.removeAtQuick(map.keyIndex("d"), 3);
        Assert.assertEquals(3, map.size());
        Assert.assertEquals(CharSequenceLongHashMap.NO_ENTRY_VALUE, map.get("d"));
        Assert.assertEquals("a", map.keys().getQuick(0));
        Assert.assertEquals("e", map.keys().getQuick(1));
        Assert.assertEquals("c", map.keys().getQuick(2));
        Assert.assertTrue(map.keys().hasOnlyNullsBeyondSizeForTesting());

        // Drain remaining entries from the head to empty.
        while (map.size() > 0) {
            CharSequence head = map.keys().getQuick(0);
            map.removeAtQuick(map.keyIndex(head), 0);
            Assert.assertEquals(CharSequenceLongHashMap.NO_ENTRY_VALUE, map.get(head));
        }
        Assert.assertEquals(0, map.size());
        Assert.assertEquals(0, map.keys().size());
        Assert.assertTrue(map.keys().hasOnlyNullsBeyondSizeForTesting());
    }

    @Test
    public void testRemoveAtQuickRelocatesCollidingKeys() {
        CharSequenceLongHashMap probe = new CharSequenceLongHashMap();
        ObjList<String> colliding = new ObjList<>();
        int targetSlot = probe.keyIndex("k0");
        colliding.add("k0");
        for (int i = 1; colliding.size() < 3; i++) {
            String candidate = "k" + i;
            if (probe.keyIndex(candidate) == targetSlot) {
                colliding.add(candidate);
            }
        }
        String head = colliding.getQuick(0);
        String middle = colliding.getQuick(1);
        String tail = colliding.getQuick(2);

        CharSequenceLongHashMap map = new CharSequenceLongHashMap();
        map.put(head, 10L);
        map.put(middle, 20L);
        map.put(tail, 30L);

        map.removeAtQuick(map.keyIndex(head), 0);

        Assert.assertEquals(2, map.size());
        Assert.assertEquals(CharSequenceLongHashMap.NO_ENTRY_VALUE, map.get(head));
        Assert.assertEquals(20L, map.get(middle));
        Assert.assertEquals(30L, map.get(tail));
        Assert.assertEquals(tail, map.keys().getQuick(0));
        Assert.assertEquals(middle, map.keys().getQuick(1));
        Assert.assertTrue(map.keys().hasOnlyNullsBeyondSizeForTesting());
    }
}