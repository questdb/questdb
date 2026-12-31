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

public abstract class AbstractLowerCaseCharSequenceHashSet implements Mutable {
    protected static final int MIN_INITIAL_CAPACITY = 16;
    protected static final CharSequence noEntryKey = null;
    protected final int initialCapacity;
    protected final double loadFactor;
    protected int capacity;
    protected int free;
    protected CharSequence[] keys;
    protected int mask;
    private int peakSize;

    public AbstractLowerCaseCharSequenceHashSet(int initialCapacity, double loadFactor) {
        if (loadFactor <= 0d || loadFactor >= 1d) {
            throw new IllegalArgumentException("0 < loadFactor < 1");
        }

        free = this.capacity = Math.max(initialCapacity, MIN_INITIAL_CAPACITY);
        this.initialCapacity = this.capacity;
        this.loadFactor = loadFactor;
        keys = new CharSequence[Numbers.ceilPow2((int) (this.capacity / loadFactor))];
        mask = keys.length - 1;
    }

    /**
     * Returns how many keys the set holds before it grows.
     */
    public int capacity() {
        return capacity;
    }

    @Override
    public void clear() {
        if (free != capacity) {
            if (size() > peakSize) {
                peakSize = size();
            }
            Arrays.fill(keys, noEntryKey);
            free = capacity;
        }
    }

    public boolean contains(CharSequence key) {
        return keyIndex(key) < 0;
    }

    public boolean contains(CharSequence key, int lo, int hi) {
        return keyIndex(key, lo, hi) < 0;
    }

    public boolean excludes(CharSequence key) {
        return keyIndex(key) > -1;
    }

    public boolean excludes(CharSequence key, int lo, int hi) {
        return keyIndex(key, lo, hi) > -1;
    }

    public CharSequence getKey(int index) {
        return keys[index];
    }

    public int getKeyCount() {
        return keys.length;
    }

    public int keyIndex(CharSequence key) {
        int index = (int) Hash.hashInt64(Chars.lowerCaseHashCode(key)) & mask;

        if (keys[index] == noEntryKey) {
            return index;
        }

        if (Chars.equalsIgnoreCase(key, keys[index])) {
            return -index - 1;
        }

        return probe(key, index);
    }

    /**
     * Same as {@link #keyIndex(CharSequence)}, for a caller that holds the key's {@link Chars#lowerCaseHashCode(CharSequence)}
     * already, so that a hot path does not hash the key again on every lookup, see
     * {@link io.questdb.cairo.TableToken#getTableNameLowerCaseHashCode()}. A String key is compared with the String
     * keys of the map through {@link String#charAt(int)}, which the JIT inlines.
     */
    public int keyIndex(CharSequence key, int lowerCaseHashCode) {
        int index = (int) Hash.hashInt64(lowerCaseHashCode) & mask;
        CharSequence mapKey;
        while ((mapKey = keys[index]) != noEntryKey) {
            if (keyEquals(key, mapKey)) {
                return -index - 1;
            }
            index = (index + 1) & mask;
        }
        return index;
    }

    public int keyIndex(CharSequence key, int lo, int hi) {
        int index = (int) Hash.hashInt64(Chars.lowerCaseHashCode(key, lo, hi)) & mask;

        if (keys[index] == noEntryKey) {
            return index;
        }

        CharSequence cs = keys[index];
        if (Chars.equalsLowerCase(key, lo, hi, cs, 0, cs.length())) {
            return -index - 1;
        }
        return probe(key, lo, hi, index);
    }

    public int remove(CharSequence key) {
        int index = keyIndex(key);
        if (index < 0) {
            removeAt(index);
            return -index - 1;
        }
        return -1;
    }

    public void removeAt(int index) {
        if (index < 0) {
            if (size() > peakSize) {
                peakSize = size();
            }
            int from = -index - 1;
            erase(from);
            free++;

            // after we have freed up a slot
            // consider non-empty keys directly below
            // they may have been a direct hit but because
            // directly hit slot wasn't empty these keys would
            // have moved.
            //
            // After slot if freed these keys require re-hash
            from = (from + 1) & mask;
            for (
                    CharSequence key = keys[from];
                    key != noEntryKey;
                    from = (from + 1) & mask, key = keys[from]
            ) {
                int idealHit = (int) Hash.hashInt64(Chars.lowerCaseHashCode(key)) & mask;
                if (idealHit != from) {
                    int to;
                    if (keys[idealHit] != noEntryKey) {
                        to = probe(key, idealHit);
                    } else {
                        to = idealHit;
                    }

                    if (to > -1) {
                        move(from, to);
                    }
                }
            }
        }
    }

    public int size() {
        return capacity - free;
    }

    /**
     * Returns the most keys the set held at once since the previous call, or since it was created, and starts counting
     * again, see {@link Trimmable#takePeakSize()}.
     */
    public int takePeakSize() {
        final int peak = Math.max(peakSize, size());
        peakSize = 0;
        return peak;
    }

    // Chars.equalsIgnoreCase(), with a loop of its own for two Strings: String.charAt() inlines, where charAt() through
    // CharSequence turns into a virtual call once many kinds of CharSequence have passed through Chars. The loop stays
    // out of Chars.equalsIgnoreCase() on purpose: the JIT inlines that method into hot callers such as
    // ConcurrentHashMap.get(), and a larger body stops the JIT from inlining those callers in turn.
    private static boolean keyEquals(CharSequence key, CharSequence mapKey) {
        // A map often holds the very instance it is looked up with, such as a key of another map whose keys it took:
        // equal without reading a char, as Chars.equalsIgnoreCase() checks too.
        if (key == mapKey) {
            return true;
        }
        if (key instanceof String s && mapKey instanceof String m) {
            final int len = s.length();
            if (len != m.length()) {
                return false;
            }
            for (int i = 0; i < len; i++) {
                final char sc = s.charAt(i);
                final char mc = m.charAt(i);
                // equal chars are equal in lower case too, and a map mostly holds a key spelled as it is looked up
                if (sc != mc && Character.toLowerCase(sc) != Character.toLowerCase(mc)) {
                    return false;
                }
            }
            return true;
        }
        return Chars.equalsIgnoreCase(key, mapKey);
    }

    private int probe(CharSequence key, int index) {
        do {
            index = (index + 1) & mask;
            if (keys[index] == noEntryKey) {
                return index;
            }
            if (Chars.equalsIgnoreCase(key, keys[index])) {
                return -index - 1;
            }
        } while (true);
    }

    private int probe(CharSequence key, int lo, int hi, int index) {
        do {
            index = (index + 1) & mask;
            if (keys[index] == noEntryKey) {
                return index;
            }
            CharSequence cs = keys[index];
            if (Chars.equalsLowerCase(key, lo, hi, cs, 0, cs.length())) {
                return -index - 1;
            }
        } while (true);
    }

    /**
     * Erases entry in array.
     *
     * @param index always positive, no arithmetic required.
     */
    abstract protected void erase(int index);

    abstract protected void move(int from, int to);

    /**
     * Empties the keys and gives them back the capacity the set was created with. It leaves alone what a subclass keeps
     * alongside the keys, which the subclass gives back itself, see {@link Trimmable#restoreInitialCapacity()}.
     */
    protected final void restoreInitialKeys() {
        if (size() > peakSize) {
            peakSize = size();
        }
        free = capacity = initialCapacity;
        final int len = Numbers.ceilPow2((int) (capacity / loadFactor));
        keys = new CharSequence[len];
        mask = len - 1;
    }
}
