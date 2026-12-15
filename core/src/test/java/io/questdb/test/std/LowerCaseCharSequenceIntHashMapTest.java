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


import io.questdb.std.LowerCaseCharSequenceIntHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.FlyweightCharSequence;
import io.questdb.std.str.StringSink;
import org.junit.Assert;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;

public class LowerCaseCharSequenceIntHashMapTest {

    @Test
    public void testClear() {
        final LowerCaseCharSequenceIntHashMap map = new LowerCaseCharSequenceIntHashMap();
        map.clear();
        Assert.assertEquals(0, map.size());
        for (int i = 0; i < 100; i++) {
            map.put("k" + i, i);
        }
        map.clear();
        Assert.assertEquals(0, map.size());
        Assert.assertEquals(0, map.keys().size());
        for (int i = 0; i < 100; i++) {
            Assert.assertEquals(-1, map.get("K" + i));
        }
        map.put("a", 1);
        Assert.assertEquals(1, map.removeEntry("A"));
        map.clear();
        map.clear();
        Assert.assertEquals(-1, map.get("a"));
        map.inc("A");
        Assert.assertEquals(1, map.get("a"));
        Assert.assertEquals(1, map.size());
    }

    @Test
    public void testInc() {
        final LowerCaseCharSequenceIntHashMap lowerCaseMap = new LowerCaseCharSequenceIntHashMap();

        lowerCaseMap.put("a", 0);
        lowerCaseMap.inc("A");
        lowerCaseMap.inc("A");
        lowerCaseMap.inc("A");
        lowerCaseMap.put("B", 42);
        lowerCaseMap.inc("b");
        lowerCaseMap.inc("C");

        Assert.assertEquals(3, lowerCaseMap.get("a"));
        Assert.assertEquals(43, lowerCaseMap.get("b"));
        Assert.assertEquals(1, lowerCaseMap.get("c"));
        Assert.assertEquals(3, lowerCaseMap.size());
    }

    @Test
    public void testPutMutableCharSequence() {
        final LowerCaseCharSequenceIntHashMap lowerCaseMap = new LowerCaseCharSequenceIntHashMap();

        StringSink ss = new StringSink();
        ss.put("a");

        lowerCaseMap.putIfAbsent(ss, 1);

        ss.clear();
        ss.put("Bb");

        lowerCaseMap.putIfAbsent(ss, 2);

        Assert.assertEquals(1, lowerCaseMap.get("A"));
        Assert.assertEquals(2, lowerCaseMap.get("bb"));

        ObjList<CharSequence> keys = lowerCaseMap.keys();
        Assert.assertEquals(2, keys.size());
        Assert.assertEquals("a", keys.get(0));
        Assert.assertEquals("Bb", keys.get(1));
    }

    @Test
    public void testPutImmutableAt() {
        final LowerCaseCharSequenceIntHashMap map = new LowerCaseCharSequenceIntHashMap(16);

        // Non-String CharSequence keys are stored by exact reference without allocating Strings.
        final FlyweightCharSequence k1 = new FlyweightCharSequence().of("Tbl.Col_A");
        final FlyweightCharSequence k2 = new FlyweightCharSequence().of("Tbl.Col_\u00C9");

        int idx1 = map.keyIndex(k1);
        Assert.assertTrue(idx1 >= 0);
        Assert.assertTrue(map.putImmutableAt(idx1, k1, 10));

        int idx2 = map.keyIndex(k2);
        Assert.assertTrue(idx2 >= 0);
        Assert.assertTrue(map.putImmutableAt(idx2, k2, 20));

        Assert.assertEquals(2, map.size());
        Assert.assertEquals(10, map.get("tbl.col_a"));
        Assert.assertEquals(20, map.get("TBL.COL_\u00E9"));
        Assert.assertSame(k1, map.keys().getQuick(0));
        Assert.assertSame(k2, map.keys().getQuick(1));

        // Updating an existing slot returns false and preserves size and original key instance.
        int existingIdx = map.keyIndex("TBL.COL_A");
        Assert.assertTrue(existingIdx < 0);
        Assert.assertFalse(map.putImmutableAt(existingIdx, "TBL.COL_A", 99));
        Assert.assertEquals(2, map.size());
        Assert.assertEquals(99, map.get("tbl.col_a"));
        Assert.assertSame(k1, map.keys().getQuick(0));

        // Rehash across capacity growth preserves exact key references and case-insensitive lookup.
        final int n = 128;
        final ObjList<FlyweightCharSequence> keys = new ObjList<>(n);
        for (int i = 0; i < n; i++) {
            final FlyweightCharSequence key = new FlyweightCharSequence().of("T.C" + i);
            keys.add(key);
            final int idx = map.keyIndex(key);
            Assert.assertTrue(idx >= 0);
            Assert.assertTrue(map.putImmutableAt(idx, key, 1_000 + i));
        }
        Assert.assertEquals(2 + n, map.size());
        for (int i = 0; i < n; i++) {
            Assert.assertEquals(1_000 + i, map.get("t.c" + i));
            Assert.assertSame(keys.getQuick(i), map.keys().getQuick(2 + i));
        }

        // Removal and clear work cleanly after putImmutableAt.
        Assert.assertEquals(99, map.removeEntry("tbl.col_a"));
        Assert.assertEquals(-1, map.get("Tbl.Col_A"));
        Assert.assertEquals(1 + n, map.size());

        map.clear();
        Assert.assertEquals(0, map.size());
        Assert.assertEquals(-1, map.get("t.c0"));
    }

    @Test
    public void testRemoveEntry() {
        final LowerCaseCharSequenceIntHashMap lowerCaseMap = new LowerCaseCharSequenceIntHashMap();

        StringSink ss = new StringSink();
        ss.put("a");
        lowerCaseMap.put(ss, 1);
        ss.clear();
        ss.put("Bb");
        lowerCaseMap.put(ss, 2);

        Assert.assertEquals(1, lowerCaseMap.removeEntry("A"));
        Assert.assertEquals(1, lowerCaseMap.size());
        Assert.assertEquals(-1, lowerCaseMap.get("a"));
        Assert.assertEquals(2, lowerCaseMap.get("bb"));
        Assert.assertEquals(2, lowerCaseMap.get("Bb"));
        Assert.assertEquals(2, lowerCaseMap.removeEntry("BB"));
        Assert.assertEquals(0, lowerCaseMap.size());
    }

    @Test
    public void testSaturation() {
        final int N = 10_000;
        final Rnd rnd = new Rnd();
        final LowerCaseCharSequenceIntHashMap lowerCaseMap = new LowerCaseCharSequenceIntHashMap();
        final HashMap<String, Integer> referenceMap = new HashMap<>();
        for (int i = 0; i < N; i++) {
            String str = rnd.nextString(4);
            int value = rnd.nextInt();

            int keyIndex = lowerCaseMap.keyIndex(str, 0, str.length());
            if (lowerCaseMap.put(str, value)) {
                Assert.assertNull("at " + i, referenceMap.put(str, value));
                Assert.assertTrue(keyIndex > -1);
            } else {
                Assert.assertTrue(keyIndex < 0);
                // this should fail to put
                Assert.assertFalse(lowerCaseMap.putIfAbsent(str, value));
                lowerCaseMap.putAt(keyIndex, str, referenceMap.get(str));
            }
        }

        // verify
        for (Map.Entry<String, Integer> e : referenceMap.entrySet()) {
            Assert.assertTrue(lowerCaseMap.contains(e.getKey()));
            Assert.assertFalse(lowerCaseMap.excludes(e.getKey()));
            Assert.assertFalse(lowerCaseMap.excludes(e.getKey(), 0, e.getKey().length()));

            int keyIndex = lowerCaseMap.keyIndex(e.getKey());
            Assert.assertTrue(keyIndex < 0);
            Assert.assertEquals(e.getKey(), (int) e.getValue(), lowerCaseMap.valueAt(keyIndex));

            keyIndex = lowerCaseMap.keyIndex(e.getKey(), 0, e.getKey().length());
            Assert.assertEquals((int) e.getValue(), lowerCaseMap.valueAt(keyIndex));
        }

        for (int i = 0, n = lowerCaseMap.getKeyCount(); i < n; i++) {
            CharSequence v = lowerCaseMap.getKey(i);
            if (v != null) {
                Assert.assertTrue(referenceMap.containsKey(v.toString()));
            }
        }

        // remove every forth key
        // make sure rnd generates the same keys again
        rnd.reset();

        for (int i = 0; i < N; i++) {
            String s = rnd.nextString(4);
            if (i % 4 == 0) {
                lowerCaseMap.remove(s);
                referenceMap.remove(s);
            }
        }

        // verify
        for (Map.Entry<String, Integer> e : referenceMap.entrySet()) {
            Assert.assertTrue(e.getKey(), lowerCaseMap.contains(e.getKey()));
        }

        for (int i = 0, n = lowerCaseMap.getKeyCount(); i < n; i++) {
            CharSequence v = lowerCaseMap.getKey(i);
            if (v != null) {
                Assert.assertTrue(referenceMap.containsKey(v.toString()));
            }
        }
    }

    @Test
    public void testTakePeakSize() {
        final LowerCaseCharSequenceIntHashMap map = new LowerCaseCharSequenceIntHashMap();
        Assert.assertEquals(0, map.takePeakSize());
        for (int i = 0; i < 10; i++) {
            map.put("k" + i, i);
        }
        Assert.assertEquals(10, map.takePeakSize());
        map.clear();
        Assert.assertEquals(10, map.takePeakSize());
        Assert.assertEquals(0, map.takePeakSize());

        for (int i = 0; i < 9; i++) {
            map.put("k" + i, i);
        }
        map.remove("K3");
        Assert.assertEquals(9, map.takePeakSize());
        Assert.assertEquals(8, map.takePeakSize());
        Assert.assertEquals(8, map.keys().size());
    }
}
