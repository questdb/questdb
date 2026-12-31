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

import io.questdb.std.MemoryTag;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.Utf8SequenceObjHashMap;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class Utf8SequenceObjHashMapTest {
    private static final Utf8String[] KEYS = {
            new Utf8String("a"),
            new Utf8String("b"),
            new Utf8String("c"),
            new Utf8String("d"),
            new Utf8String("e")
    };

    @Test
    public void testHashMapCompatibility() {
        final Rnd rnd = new Rnd();
        int N = 100_000;
        int memSize = 8 * 1024 * 1024;
        long mem = Unsafe.malloc(memSize, MemoryTag.NATIVE_DEFAULT);
        HashMap<String, Integer> hashMap = new HashMap<>();
        ArrayList<String> list = new ArrayList<>();
        final DirectUtf8String dus = new DirectUtf8String();
        Utf8SequenceObjHashMap<Integer> ourMap = new Utf8SequenceObjHashMap<>();
        try {
            // generate random strings and randomly add some of them to the HashMap
            long p = mem;
            for (int i = 0; i < N; i++) {
                String s = rnd.nextString(rnd.nextInt(10));
                list.add(s);
                if (rnd.nextBoolean()) {
                    Object v = hashMap.put(s, i);
                    boolean added = ourMap.put(new Utf8String(s), i);

                    // if we can add string to HashMap, we must be able to add it to our map too.
                    // Opposite is true also. Both maps must behave the same
                    if (v == null) {
                        Assert.assertTrue(added);
                    } else {
                        Assert.assertFalse(added);
                    }
                }
                // copy each string to the memory
                int len = s.length();
                Unsafe.putInt(p, len);
                Utf8s.strCpyAscii(s, len, p + 4);
                p += 4 + len;
            }

            Assert.assertEquals(hashMap.size(), ourMap.size());

            // verify contains(), excludes() and get()
            // sequential access to our memory
            p = mem;
            for (int i = 0; i < N; i++) {
                String s = list.get(i);
                int len = s.length();
                p += 4;
                dus.of(p, p + len);
                Assert.assertEquals(hashMap.containsKey(s), ourMap.contains(dus));
                Assert.assertNotEquals(hashMap.containsKey(s), ourMap.excludes(dus));

                Object v = hashMap.get(s);
                Integer k = ourMap.get(dus);
                Assert.assertEquals(k, ourMap.get(new Utf8String(s)));

                if (v == null) {
                    Assert.assertNull(k);
                    Assert.assertTrue(ourMap.keyIndex(dus) > -1);
                } else {
                    Assert.assertEquals(v, k);
                    int keyIndex = ourMap.keyIndex(dus);
                    Assert.assertTrue(keyIndex < 0);
                    Assert.assertEquals(k, ourMap.valueAt(keyIndex));
                }
                p += len;
            }

            // verify iteration of keys
            for (int i = 0, n = ourMap.size(); i < n; i++) {
                int k = ourMap.valueQuick(i);
                Object v = hashMap.get(ourMap.keys().getQuick(i).toString());
                Assert.assertNotNull(v);
                Assert.assertEquals((int) v, k);
            }

            // verify remove()
            p = mem;
            for (int i = 0; i < N; i++) {
                String s = list.get(i);
                int len = s.length();
                p += 4;
                dus.of(p, p + len);
                if (hashMap.containsKey(s)) {
                    if (rnd.nextBoolean()) {
                        Object v = hashMap.remove(s);
                        Assert.assertNotNull(v);
                        ourMap.remove(dus);
                    }
                } else {
                    Assert.assertEquals(-1, ourMap.remove(dus));
                }
                p += len;
            }

            // compare HashMap to our map after random removal
            p = mem;
            for (int i = 0; i < N; i++) {
                String s = list.get(i);
                int len = s.length();
                p += 4;
                dus.of(p, p + len);
                Object v = hashMap.get(s);
                if (v != null) {
                    Assert.assertEquals(v, ourMap.get(dus));
                } else {
                    Assert.assertNull(ourMap.get(dus));
                }
                p += len;
            }
        } finally {
            Unsafe.free(mem, memSize, MemoryTag.NATIVE_DEFAULT);
        }
    }

    @Test
    public void testHashMapUtf8() {
        final int N = 256;
        final int memSize = 2 * N;
        long mem = Unsafe.malloc(memSize, MemoryTag.NATIVE_DEFAULT);
        final DirectUtf8String dus = new DirectUtf8String();
        Utf8SequenceObjHashMap<Integer> map = new Utf8SequenceObjHashMap<>();
        try {
            final String utf16Str = "ъ";
            final byte[] utf8Bytes = utf16Str.getBytes(StandardCharsets.UTF_8);
            assert utf8Bytes.length == 2;
            for (int i = 0; i < N; i++) {
                for (int j = 0; j < 2; j++) {
                    Unsafe.putByte(mem + (long) 2 * i + j, utf8Bytes[j]);
                }
            }

            for (int i = 0; i < N; i++) {
                dus.of(mem, mem + (long) 2 * i);
                Assert.assertNull(map.get(dus));

                final Utf8String bcs = Utf8String.newInstance(dus);
                map.put(Utf8String.newInstance(dus), i);
                Assert.assertEquals(i, (int) map.get(dus));
                Assert.assertEquals(i, (int) map.get(bcs));
            }
        } finally {
            Unsafe.free(mem, memSize, MemoryTag.NATIVE_DEFAULT);
        }
    }

    @Test
    public void testRemoveAtQuick() {
        final Utf8SequenceObjHashMap<Integer> single = new Utf8SequenceObjHashMap<>();
        final Utf8String only = new Utf8String("only");
        single.put(only, 10);
        single.removeAtQuick(single.keyIndex(only), 0);
        Assert.assertEquals(0, single.size());
        Assert.assertEquals(0, single.keys().size());
        Assert.assertNull(single.get(only));
        Assert.assertTrue(single.keyIndex(only) >= 0);
        Assert.assertTrue(single.keys().hasOnlyNullsBeyondSizeForTesting());
        Assert.assertTrue(single.put(only, 20));
        Assert.assertEquals(1, single.size());
        Assert.assertEquals(Integer.valueOf(20), single.get(only));
        Assert.assertEquals(Integer.valueOf(20), single.valueQuick(0));

        final Utf8SequenceObjHashMap<Integer> map = new Utf8SequenceObjHashMap<>();
        final Utf8String first = new Utf8String("first");
        final Utf8String middle = new Utf8String("middle");
        final Utf8String last = new Utf8String("last");
        map.put(first, 1);
        map.put(middle, 2);
        map.put(last, 3);

        map.removeAtQuick(map.keyIndex(middle), 1);

        Assert.assertEquals(2, map.size());
        Assert.assertNull(map.get(middle));
        Assert.assertTrue(map.keyIndex(middle) >= 0);
        Assert.assertEquals(-1, map.remove(middle));
        Assert.assertSame(first, map.keys().getQuick(0));
        Assert.assertSame(last, map.keys().getQuick(1));
        Assert.assertEquals(Integer.valueOf(1), map.valueQuick(0));
        Assert.assertEquals(Integer.valueOf(3), map.valueQuick(1));
        Assert.assertEquals(Integer.valueOf(1), map.get(first));
        Assert.assertEquals(Integer.valueOf(3), map.get(last));
        Assert.assertTrue(map.keys().hasOnlyNullsBeyondSizeForTesting());

        // Re-inserting a removed key appends it cleanly and restores lookup.
        Assert.assertTrue(map.put(middle, 22));
        Assert.assertEquals(3, map.size());
        Assert.assertSame(middle, map.keys().getQuick(2));
        Assert.assertEquals(Integer.valueOf(22), map.get(middle));
        Assert.assertEquals(Integer.valueOf(22), map.valueQuick(2));
    }

    @Test
    public void testRemoveAtQuickMaintainsMapAndKeyListConsistency() {
        Utf8SequenceObjHashMap<Integer> map = newMap();
        removeAtQuick(map, 0);
        assertMap(map, "e", "b", "c", "d");

        map = newMap();
        removeAtQuick(map, 2);
        assertMap(map, "a", "b", "e", "d");

        // next-to-last index: the swap-in key is the one right behind it
        map = newMap();
        removeAtQuick(map, 3);
        assertMap(map, "a", "b", "c", "e");

        // last index: popLast() returns the key being removed, so setQuick() must not run
        map = newMap();
        removeAtQuick(map, 4);
        assertMap(map, "a", "b", "c", "d");

        map = newMap();
        removeAtQuick(map, 1);
        assertMap(map, "a", "e", "c", "d");
        removeAtQuick(map, 1);
        assertMap(map, "a", "d", "c");

        // drain from the head, down to the single-element map and to empty
        map = newMap();
        removeAtQuick(map, 0);
        assertMap(map, "e", "b", "c", "d");
        removeAtQuick(map, 0);
        assertMap(map, "d", "b", "c");
        removeAtQuick(map, 0);
        assertMap(map, "c", "b");
        removeAtQuick(map, 0);
        assertMap(map, "b");
        removeAtQuick(map, 0);
        assertMap(map);

        // drain from the tail, so every removal takes the last-index branch
        map = newMap();
        removeAtQuick(map, 4);
        assertMap(map, "a", "b", "c", "d");
        removeAtQuick(map, 3);
        assertMap(map, "a", "b", "c");
        removeAtQuick(map, 2);
        assertMap(map, "a", "b");
        removeAtQuick(map, 1);
        assertMap(map, "a");
        removeAtQuick(map, 0);
        assertMap(map);

        // re-insert all removed keys into the drained map
        for (int i = 0; i < KEYS.length; i++) {
            Assert.assertTrue(map.put(KEYS[i], i + 1));
        }
        assertMap(map, "a", "b", "c", "d", "e");
    }

    @Test
    public void testRemoveAtQuickRelocatesCollidingKeys() {
        final List<Utf8String> collidingKeys = findCollidingKeys(3);
        final Utf8String head = collidingKeys.get(0);
        final Utf8String middle = collidingKeys.get(1);
        final Utf8String tail = collidingKeys.get(2);
        final int sharedSlot = new Utf8SequenceObjHashMap<Integer>().keyIndex(head);

        // 1. Remove head of probe chain: middle relocates into sharedSlot.
        Utf8SequenceObjHashMap<Integer> map = new Utf8SequenceObjHashMap<>();
        map.put(head, 1);
        map.put(middle, 2);
        map.put(tail, 3);

        Assert.assertEquals(sharedSlot, slotOf(map, head));
        Assert.assertNotEquals(sharedSlot, slotOf(map, middle));
        Assert.assertNotEquals(sharedSlot, slotOf(map, tail));

        map.removeAtQuick(map.keyIndex(head), 0);

        Assert.assertEquals(sharedSlot, slotOf(map, middle));
        Assert.assertEquals(2, map.size());
        Assert.assertNull(map.get(head));
        Assert.assertTrue(map.keyIndex(head) >= 0);
        Assert.assertEquals(Integer.valueOf(2), map.get(middle));
        Assert.assertEquals(Integer.valueOf(3), map.get(tail));
        Assert.assertSame(tail, map.keys().getQuick(0));
        Assert.assertSame(middle, map.keys().getQuick(1));
        Assert.assertEquals(Integer.valueOf(3), map.valueQuick(0));
        Assert.assertEquals(Integer.valueOf(2), map.valueQuick(1));
        Assert.assertTrue(map.keys().hasOnlyNullsBeyondSizeForTesting());

        Assert.assertTrue(map.put(head, 11));
        Assert.assertEquals(3, map.size());
        Assert.assertEquals(Integer.valueOf(11), map.get(head));
        Assert.assertEquals(Integer.valueOf(2), map.get(middle));
        Assert.assertEquals(Integer.valueOf(3), map.get(tail));

        // 2. Remove middle of probe chain: tail compacts into middle's slot.
        map = new Utf8SequenceObjHashMap<>();
        map.put(head, 1);
        map.put(middle, 2);
        map.put(tail, 3);
        final int middleSlot = slotOf(map, middle);

        map.removeAtQuick(map.keyIndex(middle), 1);

        Assert.assertEquals(sharedSlot, slotOf(map, head));
        Assert.assertEquals(middleSlot, slotOf(map, tail));
        Assert.assertEquals(2, map.size());
        Assert.assertNull(map.get(middle));
        Assert.assertTrue(map.keyIndex(middle) >= 0);
        Assert.assertEquals(Integer.valueOf(1), map.get(head));
        Assert.assertEquals(Integer.valueOf(3), map.get(tail));
        Assert.assertSame(head, map.keys().getQuick(0));
        Assert.assertSame(tail, map.keys().getQuick(1));
        Assert.assertTrue(map.keys().hasOnlyNullsBeyondSizeForTesting());

        // 3. Remove tail of probe chain, then drain and re-insert all colliding keys.
        map = new Utf8SequenceObjHashMap<>();
        map.put(head, 1);
        map.put(middle, 2);
        map.put(tail, 3);

        map.removeAtQuick(map.keyIndex(tail), 2);

        Assert.assertEquals(sharedSlot, slotOf(map, head));
        Assert.assertEquals(middleSlot, slotOf(map, middle));
        Assert.assertEquals(2, map.size());
        Assert.assertNull(map.get(tail));
        Assert.assertTrue(map.keyIndex(tail) >= 0);
        Assert.assertEquals(Integer.valueOf(1), map.get(head));
        Assert.assertEquals(Integer.valueOf(2), map.get(middle));
        Assert.assertSame(head, map.keys().getQuick(0));
        Assert.assertSame(middle, map.keys().getQuick(1));
        Assert.assertTrue(map.keys().hasOnlyNullsBeyondSizeForTesting());

        map.removeAtQuick(map.keyIndex(head), 0);
        Assert.assertEquals(sharedSlot, slotOf(map, middle));
        Assert.assertEquals(1, map.size());
        Assert.assertEquals(Integer.valueOf(2), map.get(middle));
        map.removeAtQuick(map.keyIndex(middle), 0);
        Assert.assertEquals(0, map.size());
        Assert.assertTrue(map.keys().hasOnlyNullsBeyondSizeForTesting());

        Assert.assertTrue(map.put(head, 101));
        Assert.assertTrue(map.put(middle, 102));
        Assert.assertTrue(map.put(tail, 103));
        Assert.assertEquals(3, map.size());
        Assert.assertEquals(Integer.valueOf(101), map.get(head));
        Assert.assertEquals(Integer.valueOf(102), map.get(middle));
        Assert.assertEquals(Integer.valueOf(103), map.get(tail));
    }

    private static void assertMap(Utf8SequenceObjHashMap<Integer> map, String... expectedKeys) {
        Assert.assertEquals(expectedKeys.length, map.size());
        Assert.assertEquals(expectedKeys.length, map.keys().size());
        for (int i = 0; i < expectedKeys.length; i++) {
            final int ordinal = expectedKeys[i].charAt(0) - 'a';
            Assert.assertSame(KEYS[ordinal], map.keys().getQuick(i));
            Assert.assertEquals(ordinal + 1, (int) map.valueQuick(i));
            Assert.assertEquals(ordinal + 1, (int) map.get(KEYS[ordinal]));
            Assert.assertTrue(map.keyIndex(KEYS[ordinal]) < 0);
        }
        for (int ordinal = 0; ordinal < KEYS.length; ordinal++) {
            boolean isExpected = false;
            for (String expectedKey : expectedKeys) {
                if (expectedKey.charAt(0) - 'a' == ordinal) {
                    isExpected = true;
                    break;
                }
            }
            if (!isExpected) {
                Assert.assertNull(map.get(KEYS[ordinal]));
                Assert.assertTrue(map.keyIndex(KEYS[ordinal]) >= 0);
                Assert.assertEquals(-1, map.remove(KEYS[ordinal]));
            }
        }
        Assert.assertTrue(map.keys().hasOnlyNullsBeyondSizeForTesting());
    }

    private static List<Utf8String> findCollidingKeys(int keyCount) {
        // keyIndex() on an empty map returns the key's ideal slot, so keys sharing
        // that index collide and form a probe chain in the open-addressed table.
        final Utf8SequenceObjHashMap<Integer> emptyMap = new Utf8SequenceObjHashMap<>();
        final Map<Integer, List<Utf8String>> keysBySlot = new HashMap<>();
        for (int i = 0; i < 10_000; i++) {
            final Utf8String key = new Utf8String("key" + i);
            final List<Utf8String> keys = keysBySlot.computeIfAbsent(emptyMap.keyIndex(key), slot -> new ArrayList<>());
            keys.add(key);
            if (keys.size() == keyCount) {
                return keys;
            }
        }
        throw new AssertionError("could not find " + keyCount + " colliding keys");
    }

    private static Utf8SequenceObjHashMap<Integer> newMap() {
        final Utf8SequenceObjHashMap<Integer> map = new Utf8SequenceObjHashMap<>();
        for (int i = 0; i < KEYS.length; i++) {
            map.put(KEYS[i], i + 1);
        }
        return map;
    }

    private static void removeAtQuick(Utf8SequenceObjHashMap<Integer> map, int listIndex) {
        final Utf8String key = map.keys().getQuick(listIndex);
        map.removeAtQuick(map.keyIndex(key), listIndex);
        Assert.assertNull(map.get(key));
        Assert.assertTrue(map.keyIndex(key) >= 0);
    }

    private static int slotOf(Utf8SequenceObjHashMap<Integer> map, Utf8Sequence key) {
        final int keyIndex = map.keyIndex(key);
        Assert.assertTrue(keyIndex < 0);
        return -keyIndex - 1;
    }
}
