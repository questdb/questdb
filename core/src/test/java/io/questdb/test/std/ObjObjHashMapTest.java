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
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.Rnd;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.lang.ref.WeakReference;

public class ObjObjHashMapTest {
    @Test
    public void testAll() {

        Rnd rnd = new Rnd();
        // populate map
        ObjObjHashMap<Integer, CharSequence> map = new ObjObjHashMap<>();
        final int N = 1000;
        for (int i = 0; i < N; i++) {
            CharSequence cs = rnd.nextChars(15);
            map.put(rnd.nextInt(), cs.toString());
        }
        Assert.assertEquals(N, map.size());

        rnd.reset();

        // assert that map contains the values we just added
        for (int i = 0; i < N; i++) {
            CharSequence cs = rnd.nextChars(15);
            int value = rnd.nextInt();
            Assert.assertFalse(map.excludes(value));
            Assert.assertEquals(cs, map.get(value));
        }

        Rnd rnd2 = new Rnd();

        rnd.reset();

        // remove some keys and assert that the size() complies
        int removed = 0;
        for (int i = 0; i < N; i++) {
            rnd.nextChars(15);
            int value = rnd.nextInt();
            if (rnd2.nextPositiveInt() % 16 == 0) {
                Assert.assertTrue(map.remove(value) > -1);
                Assert.assertEquals(-1, map.remove((value * 872) ^ value));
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
            int value = rnd.nextInt();
            if (rnd2.nextPositiveInt() % 16 == 0) {
                Assert.assertTrue(map.excludes(value));
            } else {
                Assert.assertFalse(map.excludes(value));

                int index = map.keyIndex(value);
                TestUtils.assertEquals(cs, map.valueAt(index));

                // update value
                map.putAt(index, value, rnd3.nextChars(5));
            }
        }

        // assert that update is visible correctly

        rnd3.reset();
        rnd2.reset();
        rnd.reset();

        // assert that keys we didn't remove are still there and
        // keys we removed are not
        for (int i = 0; i < N; i++) {
            rnd.nextChars(15);
            int value = rnd.nextInt();
            if (rnd2.nextPositiveInt() % 16 == 0) {
                Assert.assertTrue(map.excludes(value));
            } else {
                Assert.assertFalse(map.excludes(value));
                TestUtils.assertEquals(rnd3.nextChars(3), map.get(value));
            }
        }
    }

    @Test
    public void testCapacity() {
        // A map holds fewer keys than its capacity until the put of the key that fills it, which doubles the
        // capacity. clear() keeps the capacity, and the initial capacity is 16 at least.
        Assert.assertEquals(16, new ObjObjHashMap<>().capacity());
        Assert.assertEquals(16, new ObjObjHashMap<>(4).capacity());
        Assert.assertEquals(64, new ObjObjHashMap<>(64).capacity());
        final ObjObjHashMap<Integer, Integer> map = new ObjObjHashMap<>(16);
        for (int i = 0; i < 15; i++) {
            map.put(i, i);
        }
        Assert.assertEquals(15, map.size());
        Assert.assertEquals(16, map.capacity());
        map.put(15, 15);
        Assert.assertEquals(16, map.size());
        Assert.assertEquals(32, map.capacity());
        map.clear();
        Assert.assertEquals(0, map.size());
        Assert.assertEquals(32, map.capacity());
    }

    @Test
    public void testClearAndReuse() {
        final ObjObjHashMap<String, String> map = new ObjObjHashMap<>();
        for (int i = 0; i < 100; i++) {
            map.put("k" + i, "v" + i);
        }
        map.clear();
        Assert.assertEquals(0, map.size());
        Assert.assertNull(map.get("k1"));
        Assert.assertFalse(map.iterator().hasNext());

        map.put("k1", "v1");
        map.put("k2", "v2");
        Assert.assertEquals(2, map.size());
        Assert.assertTrue(map.remove("k1") > -1);
        Assert.assertTrue(map.excludes("k1"));
        Assert.assertEquals("v2", map.get("k2"));
        int count = 0;
        for (ObjObjHashMap.Entry<String, String> e : map) {
            Assert.assertEquals("k2", e.key);
            count++;
        }
        Assert.assertEquals(1, count);
    }

    @Test
    public void testClearAndTrim() {
        final ObjObjHashMap<String, String> map = new ObjObjHashMap<>(16);
        Assert.assertEquals(16, map.capacity());
        for (int i = 0; i < 1_000; i++) {
            map.put("k" + i, "v" + i);
        }
        final int capacity = map.capacity();
        Assert.assertTrue(capacity >= 1_000);
        map.clearAndTrim(capacity);
        Assert.assertEquals(0, map.size());
        Assert.assertEquals(capacity, map.capacity());
        Assert.assertNull(map.get("k5"));
        for (int i = 0; i < 1_000; i++) {
            map.put("k" + i, "v" + i);
        }
        map.clearAndTrim(capacity - 1);
        Assert.assertEquals(0, map.size());
        Assert.assertEquals(16, map.capacity());
        Assert.assertNull(map.get("k5"));
        for (int i = 0; i < 100; i++) {
            map.put("n" + i, "w" + i);
        }
        Assert.assertEquals(100, map.size());
        Assert.assertEquals("w99", map.get("n99"));
        Assert.assertNull(map.get("k99"));
    }

    @Test
    public void testClearReleasesValues() {
        final ObjObjHashMap<Integer, Object> map = new ObjObjHashMap<>();
        // more values than the initial capacity, so that the map rehashes
        final ObjList<WeakReference<Object>> values = putValues(map, 100);
        map.clear();
        Assert.assertEquals(0, map.size());
        int retainedCount = values.size();
        for (int attempt = 0; attempt < 10 && retainedCount > 0; attempt++) {
            System.gc();
            retainedCount = 0;
            for (int i = 0, n = values.size(); i < n; i++) {
                if (values.getQuick(i).get() != null) {
                    retainedCount++;
                }
            }
        }
        Assert.assertEquals("values the cleared map keeps", 0, retainedCount);

        // the cleared map works as a new one
        Assert.assertTrue(map.excludes(1));
        Assert.assertNull(map.get(1));
        map.put(1, "one");
        Assert.assertEquals(1, map.size());
        Assert.assertEquals("one", map.get(1));
        Assert.assertNull(map.get(2));
    }

    // Puts count values into the map, and returns weak references to them, so that only the map keeps them.
    @Test
    public void testTakePeakSize() {
        final ObjObjHashMap<Integer, String> map = new ObjObjHashMap<>();
        Assert.assertEquals(0, map.takePeakSize());
        for (int i = 0; i < 10; i++) {
            map.put(i, Integer.toString(i));
        }
        Assert.assertEquals(10, map.takePeakSize());
        map.clear();
        Assert.assertEquals(10, map.takePeakSize());
        Assert.assertEquals(0, map.takePeakSize());

        for (int i = 0; i < 9; i++) {
            map.put(i, Integer.toString(i));
        }
        map.remove(3);
        Assert.assertEquals(9, map.takePeakSize());
        Assert.assertEquals(8, map.takePeakSize());
        map.restoreInitialCapacity();
        Assert.assertEquals(8, map.takePeakSize());
        Assert.assertEquals(0, map.takePeakSize());
    }

    private static ObjList<WeakReference<Object>> putValues(ObjObjHashMap<Integer, Object> map, int count) {
        final ObjList<WeakReference<Object>> values = new ObjList<>();
        for (int i = 0; i < count; i++) {
            final Object value = new Object();
            map.put(i, value);
            values.add(new WeakReference<>(value));
        }
        Assert.assertEquals(count, map.size());
        return values;
    }
}
