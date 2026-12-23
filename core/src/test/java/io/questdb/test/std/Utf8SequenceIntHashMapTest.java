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
import io.questdb.std.Utf8SequenceIntHashMap;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;

public class Utf8SequenceIntHashMapTest {

    @Test
    public void testHashMapCompatibility() {
        final Rnd rnd = new Rnd();
        int N = 100_000;
        int memSize = 8 * 1024 * 1024;
        long mem = Unsafe.malloc(memSize, MemoryTag.NATIVE_DEFAULT);
        HashMap<String, Integer> hashMap = new HashMap<>();
        ArrayList<String> list = new ArrayList<>();
        final DirectUtf8String dus = new DirectUtf8String();
        Utf8SequenceIntHashMap ourMap = new Utf8SequenceIntHashMap();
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
                int k = ourMap.get(dus);
                Assert.assertEquals(k, ourMap.get(new Utf8String(s)));

                if (v == null) {
                    Assert.assertEquals(-1, k);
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
                    Assert.assertEquals(-1, ourMap.get(dus));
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
        Utf8SequenceIntHashMap map = new Utf8SequenceIntHashMap();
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
                Assert.assertEquals(-1, map.get(dus));

                final Utf8String bcs = Utf8String.newInstance(dus);
                map.put(Utf8String.newInstance(dus), i);
                Assert.assertEquals(i, map.get(dus));
                Assert.assertEquals(i, map.get(bcs));
            }
        } finally {
            Unsafe.free(mem, memSize, MemoryTag.NATIVE_DEFAULT);
        }
    }

    @Test
    public void testPutAll() {
        final int N = 256;
        Utf8SequenceIntHashMap mapA = new Utf8SequenceIntHashMap();
        Utf8SequenceIntHashMap mapB = new Utf8SequenceIntHashMap();

        final Utf8StringSink sink = new Utf8StringSink();
        for (int i = 0; i < N; i++) {
            sink.clear();
            for (int j = 0; j < i; j++) {
                sink.put("ъ");
            }

            Assert.assertEquals(-1, mapA.get(sink));
            Assert.assertEquals(-1, mapB.get(sink));

            mapA.put(sink, i);
            Assert.assertEquals(i, mapA.get(sink));
        }

        mapB.putAll(mapA);

        Assert.assertEquals(mapA.size(), mapB.size());

        for (int i = 0; i < N; i++) {
            sink.clear();
            for (int j = 0; j < i; j++) {
                sink.put("ъ");
            }

            Assert.assertEquals(i, mapA.get(sink));
            Assert.assertEquals(i, mapB.get(sink));
        }
    }

    @Test
    public void testTruncate() {
        final Rnd rnd = new Rnd();
        for (int round = 0; round < 50; round++) {
            final Utf8SequenceIntHashMap map = new Utf8SequenceIntHashMap();
            final HashMap<String, Integer> expected = new HashMap<>();
            final ArrayList<String> keys = new ArrayList<>();
            // Few distinct keys make truncated keys come back, many make the probe chains long.
            final int distinctKeys = 1 + rnd.nextInt(2_000);
            for (int step = 0; step < 100; step++) {
                for (int i = 0, n = rnd.nextInt(100); i < n; i++) {
                    final String key = "k" + rnd.nextInt(distinctKeys);
                    final boolean isNew = !expected.containsKey(key);
                    Assert.assertEquals(isNew, map.put(new Utf8String(key), isNew ? keys.size() : expected.get(key)));
                    if (isNew) {
                        expected.put(key, keys.size());
                        keys.add(key);
                    }
                }
                final int size = switch (rnd.nextInt(8)) {
                    case 0 -> 0;
                    case 1 -> keys.size();
                    case 2 -> keys.size() + 1;
                    default -> keys.size() - rnd.nextInt(keys.size() + 1);
                };
                map.truncate(size);
                while (keys.size() > size) {
                    expected.remove(keys.removeLast());
                }

                Assert.assertEquals(keys.size(), map.size());
                Assert.assertEquals(keys.size(), map.keys().size());
                for (int i = 0, n = keys.size(); i < n; i++) {
                    Assert.assertEquals(keys.get(i), map.keys().getQuick(i).toString());
                    Assert.assertEquals(i, map.valueQuick(i));
                }
                for (int i = 0; i < distinctKeys; i++) {
                    Assert.assertEquals(expected.getOrDefault("k" + i, -1).intValue(), map.get(new Utf8String("k" + i)));
                }
            }
        }
    }

    @Test
    public void testTruncateComparesNoKeptKey() {
        final int[] comparisons = new int[1];
        final Utf8SequenceIntHashMap map = new Utf8SequenceIntHashMap();
        for (int i = 0; i < 10_000; i++) {
            map.put(new CountingKey("k" + i, comparisons), i);
        }
        comparisons[0] = 0;
        map.truncate(5_000);
        Assert.assertEquals(0, comparisons[0]);
        Assert.assertEquals(5_000, map.size());
        Assert.assertEquals(4_999, map.get(new Utf8String("k4999")));
        Assert.assertEquals(-1, map.get(new Utf8String("k5000")));
    }

    private static class CountingKey extends Utf8String {
        private final int[] comparisons;

        private CountingKey(String value, int[] comparisons) {
            super(value);
            this.comparisons = comparisons;
        }

        @Override
        public boolean equals(Object other) {
            comparisons[0]++;
            return super.equals(other);
        }

        @Override
        public int hashCode() {
            return super.hashCode();
        }
    }
}
