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


import io.questdb.cairo.TableToken;
import io.questdb.std.Chars;
import io.questdb.std.Hash;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Rnd;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class LowerCaseCharSequenceObjHashMapTest {

    @Test
    public void testClear() {
        final LowerCaseCharSequenceObjHashMap<Integer> map = new LowerCaseCharSequenceObjHashMap<>();
        map.clear();
        Assert.assertEquals(0, map.size());
        for (int i = 0; i < 100; i++) {
            map.put("k" + i, i);
        }
        map.clear();
        Assert.assertEquals(0, map.size());
        Assert.assertEquals(0, map.keys().size());
        for (int i = 0; i < 100; i++) {
            Assert.assertNull(map.get("K" + i));
        }
        map.put("a", 1);
        map.remove("A");
        map.clear();
        map.clear();
        Assert.assertNull(map.get("a"));
        map.put("A", 2);
        Assert.assertEquals(Integer.valueOf(2), map.get("a"));
        Assert.assertEquals(1, map.size());
    }

    @Test
    public void testKeyIndexWithLowerCaseHashCode() {
        final LowerCaseCharSequenceObjHashMap<Integer> map = new LowerCaseCharSequenceObjHashMap<>();
        for (int i = 0; i < 100; i++) {
            map.put("Key_" + i, i);
        }
        final TableToken token = new TableToken("KEY_42", "key_42~1", null, 1, false, false, false);
        Assert.assertEquals(Chars.lowerCaseHashCode("KEY_42"), token.getTableNameLowerCaseHashCode());
        Assert.assertEquals(Integer.valueOf(42), map.valueAt(map.keyIndex(token.getTableName(), token.getTableNameLowerCaseHashCode())));
        // a name with letters outside ASCII that change case hashes as the name spelled in lower case, which a hash
        // that folds only ASCII letters gets wrong; U+0130 and U+212A, the dotted capital I and the Kelvin sign, have
        // the ASCII 'i' and 'k' as their lower case
        final TableToken nonAsciiToken = new TableToken("ÉŁΩЖ_\u0130\u212A", "éłωж_ik~2", null, 2, false, false, false);
        Assert.assertEquals(Chars.lowerCaseHashCode("éłωж_ik"), nonAsciiToken.getTableNameLowerCaseHashCode());
        map.put("éłωж_ik", 100);
        Assert.assertEquals(Integer.valueOf(100), map.valueAt(map.keyIndex(nonAsciiToken.getTableName(), nonAsciiToken.getTableNameLowerCaseHashCode())));
        // present and absent keys, in any case, land where keyIndex(key) lands
        for (int i = 0; i < 200; i++) {
            for (String key : new String[]{"key_" + i, "KEY_" + i, "Key_" + i}) {
                Assert.assertEquals(key, map.keyIndex(key), map.keyIndex(key, Chars.lowerCaseHashCode(key)));
            }
        }
    }

    @Test
    public void testKeyIndexWithLowerCaseHashCodeMatchesCharacterToLowerCase() {
        final LowerCaseCharSequenceObjHashMap<Integer> map = new LowerCaseCharSequenceObjHashMap<>();
        TestUtils.forEachCaseVariantPair(
                new Rnd(42, 7),
                (mapKey, key, isEqual) -> assertKeyIndexWithLowerCaseHashCode(map, mapKey, key, isEqual)
        );
    }

    @Test
    public void testKeyIndexWithLowerCaseHashCodeSkipsHashing() {
        // the keys count the chars a lookup reads; hashing a key would read every one of them
        final String name = "Some_Table_Name";
        final int hashCode = Chars.lowerCaseHashCode(name);
        final LowerCaseCharSequenceObjHashMap<Integer> map = new LowerCaseCharSequenceObjHashMap<>();

        // absent from an empty map: the lookup reads nothing of the key
        CountingCharSequence key = new CountingCharSequence(name);
        Assert.assertTrue(map.keyIndex(key, hashCode) > -1);
        Assert.assertEquals(0, key.charAtCount);
        Assert.assertEquals(0, key.lengthCount);

        // absent from a map of shorter keys: comparing keys of different length reads no char
        for (int i = 0; i < 1_000; i++) {
            map.put("k" + i, i);
        }
        key = new CountingCharSequence(name);
        Assert.assertTrue(map.keyIndex(key, hashCode) > -1);
        Assert.assertEquals(0, key.charAtCount);

        // present, spelled in another case: only the comparison reads the chars, each once
        map.put("SOME_table_NAME", 42);
        key = new CountingCharSequence(name);
        Assert.assertEquals(Integer.valueOf(42), map.valueAt(map.keyIndex(key, hashCode)));
        Assert.assertEquals(name.length(), key.charAtCount);
    }

    @Test
    public void testKeyIndexWithLowerCaseHashCodeWrapsAround() {
        // keys whose slot is the last one: the second key goes to the first slot, past the end of the table
        final LowerCaseCharSequenceObjHashMap<Integer> map = new LowerCaseCharSequenceObjHashMap<>();
        final int lastSlot = map.getKeyCount() - 1;
        final List<String> keys = findKeysWithSlot(lastSlot, 3);
        map.put(keys.get(0), 0);
        map.put(keys.get(1), 1);
        Assert.assertEquals(lastSlot, slotOf(map, keys.get(0)));
        Assert.assertEquals(0, slotOf(map, keys.get(1)));

        for (String key : new String[]{keys.get(0), keys.get(0).toUpperCase()}) {
            Assert.assertEquals(-lastSlot - 1, map.keyIndex(key, Chars.lowerCaseHashCode(key)));
        }
        for (String key : new String[]{keys.get(1), keys.get(1).toUpperCase()}) {
            Assert.assertEquals(-1, map.keyIndex(key, Chars.lowerCaseHashCode(key)));
            Assert.assertEquals(Integer.valueOf(1), map.valueAt(map.keyIndex(key, Chars.lowerCaseHashCode(key))));
        }
        // absent, with the same slot: the lookup walks past both keys, to the first empty slot
        Assert.assertEquals(1, map.keyIndex(keys.get(2), Chars.lowerCaseHashCode(keys.get(2))));
    }

    @Test
    public void testPutIfAbsent() {
        final LowerCaseCharSequenceObjHashMap<Integer> lowerCaseMap = new LowerCaseCharSequenceObjHashMap<>();
        lowerCaseMap.put("a", 1);

        lowerCaseMap.putIfAbsent("a", 1);
        Assert.assertEquals(1, lowerCaseMap.keys().size());

        lowerCaseMap.putIfAbsent("b", 2);
        Assert.assertEquals(2, lowerCaseMap.keys().size());
    }

    @Test
    public void testSaturation() {

        final int N = 10_000;
        final Rnd rnd = new Rnd();
        final LowerCaseCharSequenceObjHashMap<Integer> lowerCaseMap = new LowerCaseCharSequenceObjHashMap<>();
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
                lowerCaseMap.putIfAbsent(str, value);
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
            Assert.assertEquals(e.getKey(), e.getValue(), lowerCaseMap.valueAt(keyIndex));

            keyIndex = lowerCaseMap.keyIndex(e.getKey(), 0, e.getKey().length());
            Assert.assertEquals(e.getValue(), lowerCaseMap.valueAt(keyIndex));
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

    // Looks key up in a map that holds only mapKey, from the slot of mapKey, so that the lookup compares the two keys
    // whether they are equal or not, and checks the result against isEqual, which compares the chars through
    // Character.toLowerCase(). Two Strings take the loop of keyIndex(CharSequence, int), any other pair takes
    // Chars.equalsIgnoreCase().
    private static void assertKeyIndexWithLowerCaseHashCode(LowerCaseCharSequenceObjHashMap<Integer> map, String mapKey, String key, boolean isEqual) {
        final int hashCode = Chars.lowerCaseHashCode(mapKey);
        final int mask = map.getKeyCount() - 1;
        final int slot = (int) Hash.hashInt64(hashCode) & mask;
        // a key that is equal is found in the slot of mapKey, any other is absent, with the empty slot after it
        final int expectedKeyIndex = isEqual ? -slot - 1 : (slot + 1) & mask;
        final String message = "mapKey=" + mapKey + ", key=" + key;
        for (CharSequence storedKey : new CharSequence[]{mapKey, new StringBuilder(mapKey)}) {
            map.clear();
            map.put(storedKey, 1);
            Assert.assertEquals(message, expectedKeyIndex, map.keyIndex(key, hashCode));
            Assert.assertEquals(message, expectedKeyIndex, map.keyIndex(new StringBuilder(key), hashCode));
        }
    }

    private static List<String> findKeysWithSlot(int slot, int keyCount) {
        // keyIndex() on an empty map returns the key's ideal slot
        final LowerCaseCharSequenceObjHashMap<Integer> emptyMap = new LowerCaseCharSequenceObjHashMap<>();
        final List<String> keys = new ArrayList<>();
        for (int i = 0; i < 10_000; i++) {
            String key = "key" + i;
            if (emptyMap.keyIndex(key) == slot) {
                keys.add(key);
                if (keys.size() == keyCount) {
                    return keys;
                }
            }
        }
        throw new AssertionError("could not find " + keyCount + " keys with slot " + slot);
    }

    private static int slotOf(LowerCaseCharSequenceObjHashMap<Integer> map, CharSequence key) {
        int keyIndex = map.keyIndex(key);
        Assert.assertTrue(keyIndex < 0);
        return -keyIndex - 1;
    }

    // Not a String, so that a test can count the chars a lookup reads.
    private static class CountingCharSequence implements CharSequence {
        private final String value;
        private int charAtCount;
        private int lengthCount;

        private CountingCharSequence(String value) {
            this.value = value;
        }

        @Override
        public char charAt(int index) {
            charAtCount++;
            return value.charAt(index);
        }

        @Override
        public int length() {
            lengthCount++;
            return value.length();
        }

        @Override
        public CharSequence subSequence(int start, int end) {
            return value.subSequence(start, end);
        }
    }
}