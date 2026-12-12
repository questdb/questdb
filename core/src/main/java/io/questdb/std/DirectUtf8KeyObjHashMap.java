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

import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.NotNull;

import java.util.Arrays;

/**
 * Hash map from UTF-8 keys to objects that stores each key by reference instead of copying it to the heap.
 * The caller keeps every key unchanged until the next {@link #clear()}, as pooled flyweights over a parse buffer
 * are, which keeps steady-state inserts free of allocation.
 */
public class DirectUtf8KeyObjHashMap<V> extends AbstractUtf8SequenceHashSet {
    private V[] values;

    public DirectUtf8KeyObjHashMap() {
        this(8);
    }

    @SuppressWarnings("unchecked")
    public DirectUtf8KeyObjHashMap(int initialCapacity) {
        super(initialCapacity, 0.5);
        values = (V[]) new Object[keys.length];
    }

    @Override
    public void clear() {
        super.clear();
        Arrays.fill(values, null);
    }

    public V get(@NotNull Utf8Sequence key) {
        final int index = keyIndex(key);
        return index < 0 ? values[-index - 1] : null;
    }

    public void put(@NotNull DirectUtf8Sequence key, V value) {
        putAt(keyIndex(key), key, value);
    }

    public void putAt(int index, @NotNull DirectUtf8Sequence key, V value) {
        assert value != null;
        if (index < 0) {
            values[-index - 1] = value;
            return;
        }
        keys[index] = key;
        hashCodes[index] = Utf8s.hashCode(key);
        values[index] = value;
        if (--free == 0) {
            rehash();
        }
    }

    @SuppressWarnings("unchecked")
    private void rehash() {
        final int size = size();
        final int newCapacity = capacity * 2;
        free = capacity = newCapacity;
        final int len = Numbers.ceilPow2((int) (newCapacity / loadFactor));

        final Utf8Sequence[] oldKeys = keys;
        final int[] oldHashCodes = hashCodes;
        final V[] oldValues = values;
        keys = new Utf8Sequence[len];
        hashCodes = new int[len];
        values = (V[]) new Object[len];
        mask = len - 1;

        free -= size;
        for (int i = oldKeys.length; i-- > 0; ) {
            final Utf8Sequence key = oldKeys[i];
            if (key != null) {
                final int index = keyIndex(key);
                keys[index] = key;
                hashCodes[index] = oldHashCodes[i];
                values[index] = oldValues[i];
            }
        }
    }

    @Override
    protected void erase(int index) {
        keys[index] = noEntryKey;
        hashCodes[index] = 0;
        values[index] = null;
    }

    @Override
    protected void move(int from, int to) {
        keys[to] = keys[from];
        hashCodes[to] = hashCodes[from];
        values[to] = values[from];
        erase(from);
    }
}
