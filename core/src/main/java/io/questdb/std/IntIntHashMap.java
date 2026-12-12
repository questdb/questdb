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

package io.questdb.std;

import java.util.Arrays;


public class IntIntHashMap extends AbstractIntHashSet {
    // Sentinel returned by get() / valueAt() for absent keys. Hardcoded to -1
    // unlike the configurable noEntryKeyValue. Callers that may legitimately
    // store -1 as a value cannot distinguish "present with value -1" from
    // "absent" via get() and must use keyIndex() / valueAt(int) instead.
    private static final int noEntryValue = -1;
    private int[] values;

    public IntIntHashMap() {
        this(8);
    }

    public IntIntHashMap(int initialCapacity) {
        this(initialCapacity, 0.5f);
    }

    public IntIntHashMap(int initialCapacity, double loadFactor) {
        super(initialCapacity, loadFactor);
        values = new int[keys.length];
        clear();
    }

    public IntIntHashMap(int initialCapacity, double loadFactor, int noKeyValue) {
        super(initialCapacity, loadFactor, noKeyValue);
        values = new int[keys.length];
        clear();
    }

    /**
     * Empties the map, and gives it back its initial capacity when it has room for more than
     * {@code maxRetainedCapacity} keys, so that a map one large use grew does not keep that memory.
     */
    public void clearAndTrim(int maxRetainedCapacity) {
        if (capacity > maxRetainedCapacity) {
            restoreInitialCapacity();
        } else {
            clear();
        }
    }

    public int get(int key) {
        return valueAt(keyIndex(key));
    }

    public void put(int key, int value) {
        putAt(keyIndex(key), key, value);
    }

    public void putAll(IntIntHashMap other) {
        int[] otherKeys = other.keys;
        int[] otherValues = other.values;
        for (int i = 0, n = otherKeys.length; i < n; i++) {
            if (otherKeys[i] != other.noEntryKeyValue) {
                put(otherKeys[i], otherValues[i]);
            }
        }
    }

    public void putAt(int index, int key, int value) {
        if (index < 0) {
            values[-index - 1] = value;
        } else {
            keys[index] = key;
            values[index] = value;
            if (--free == 0) {
                rehash();
            }
        }
    }

    /**
     * Empties the map and gives it back the capacity it was created with, so that a map one large use grew does not
     * keep that memory.
     */
    public void restoreInitialCapacity() {
        capacity = initialCapacity;
        final int len = Numbers.ceilPow2((int) (capacity / loadFactor));
        keys = new int[len];
        values = new int[len];
        mask = len - 1;
        clear();
    }

    public int valueAt(int index) {
        return index < 0 ? values[-index - 1] : noEntryValue;
    }

    private void rehash() {
        int size = size();
        int newCapacity = capacity * 2;
        free = capacity = newCapacity;
        int len = Numbers.ceilPow2((int) (newCapacity / loadFactor));

        int[] oldValues = values;
        int[] oldKeys = keys;
        this.keys = new int[len];
        this.values = new int[len];
        Arrays.fill(keys, noEntryKeyValue);
        mask = len - 1;

        free -= size;
        for (int i = oldKeys.length; i-- > 0; ) {
            int key = oldKeys[i];
            if (key != noEntryKeyValue) {
                final int index = keyIndex(key);
                keys[index] = key;
                values[index] = oldValues[i];
            }
        }
    }

    @Override
    protected void erase(int index) {
        keys[index] = this.noEntryKeyValue;
    }

    @Override
    protected void move(int from, int to) {
        keys[to] = keys[from];
        values[to] = values[from];
        erase(from);
    }
}
