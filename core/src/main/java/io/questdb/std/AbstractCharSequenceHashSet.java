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

import org.jetbrains.annotations.NotNull;

import java.util.Arrays;

/**
 * Abstract base class for hash sets storing CharSequence keys.
 */
public abstract class AbstractCharSequenceHashSet implements Mutable {
    /**
     * Minimum initial capacity.
     */
    protected static final int MIN_INITIAL_CAPACITY = 16;
    /**
     * Marker for empty slots.
     */
    protected static final CharSequence noEntryKey = null;
    /**
     * The capacity the hash set was created with.
     */
    protected final int initialCapacity;
    /**
     * The load factor for the hash set.
     */
    protected final double loadFactor;
    /**
     * The capacity of the hash set.
     */
    protected int capacity;
    /**
     * The number of free slots.
     */
    protected int free;
    /**
     * The keys array.
     */
    protected CharSequence[] keys;
    /**
     * The mask for index calculation.
     */
    protected int mask;

    /**
     * Constructs a new hash set with the given initial capacity and load factor.
     *
     * @param initialCapacity the initial capacity
     * @param loadFactor      the load factor
     */
    public AbstractCharSequenceHashSet(int initialCapacity, double loadFactor) {
        if (loadFactor <= 0d || loadFactor >= 1d) {
            throw new IllegalArgumentException("0 < loadFactor < 1");
        }

        free = this.capacity = initialCapacity < MIN_INITIAL_CAPACITY ? MIN_INITIAL_CAPACITY : Numbers.ceilPow2(initialCapacity);
        this.initialCapacity = this.capacity;
        this.loadFactor = loadFactor;
        int len = Numbers.ceilPow2((int) (this.capacity / loadFactor));
        keys = new CharSequence[len];
        mask = len - 1;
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
            Arrays.fill(keys, noEntryKey);
            free = capacity;
        }
    }

    /**
     * Checks if the set contains the given key.
     *
     * @param key the key to check
     * @return true if the set contains the key
     */
    public boolean contains(@NotNull CharSequence key) {
        return keyIndex(key) < 0;
    }

    /**
     * Checks if the set does not contain the given key.
     *
     * @param key the key to check
     * @return true if the set does not contain the key
     */
    public boolean excludes(@NotNull CharSequence key) {
        return keyIndex(key) > -1;
    }

    /**
     * Checks if the set does not contain the given key substring.
     *
     * @param key the key to check
     * @param lo  the start index of the substring
     * @param hi  the end index of the substring
     * @return true if the set does not contain the key
     */
    public boolean excludes(CharSequence key, int lo, int hi) {
        return keyIndex(key, lo, hi) > -1;
    }

    /**
     * Returns the key at the given index.
     *
     * @param index the index (must be negative)
     * @return the key at the index
     */
    public CharSequence keyAt(int index) {
        return keys[-index - 1];
    }

    /**
     * Returns the index of a free slot where this key can be placed.
     * Returns the negative index of the key if it's already present.
     *
     * @param key the key whose slot to look for
     * @return the index of a free slot where this key can be placed,
     * or the negative index of the key if it's already present.
     */
    public int keyIndex(@NotNull CharSequence key) {
        int index = Hash.spread(Chars.hashCode(key)) & mask;
        if (keys[index] == noEntryKey) {
            return index;
        }
        if (Chars.equals(key, keys[index])) {
            return -index - 1;
        }
        return probe(key, index);
    }

    /**
     * Returns the key index for the given key substring.
     *
     * @param key the key
     * @param lo  the start index of the substring
     * @param hi  the end index of the substring
     * @return the index of a free slot or negative index if key exists
     */
    public int keyIndex(@NotNull CharSequence key, int lo, int hi) {
        int index = Hash.spread(Chars.hashCode(key, lo, hi)) & mask;
        if (keys[index] == noEntryKey) {
            return index;
        }
        CharSequence cs = keys[index];
        if (Chars.equals(key, lo, hi, cs, 0, cs.length())) {
            return -index - 1;
        }
        return probe(key, lo, hi, index);
    }

    /**
     * Removes the given key from the set.
     *
     * @param key the key to remove
     * @return the index where the key was, or -1 if not found
     */
    public int remove(@NotNull CharSequence key) {
        int index = keyIndex(key);
        if (index < 0) {
            removeAt(index);
            return -index - 1;
        }
        return -1;
    }

    /**
     * Removes the key at the given index.
     *
     * @param index the index (must be negative)
     */
    public void removeAt(int index) {
        if (index < 0) {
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
                int idealHit = Hash.spread(Chars.hashCode(key)) & mask;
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

    /**
     * Returns the number of elements in the set.
     *
     * @return the size
     */
    public int size() {
        return capacity - free;
    }

    private int probe(CharSequence key, int index) {
        do {
            index = (index + 1) & mask;
            if (keys[index] == noEntryKey) {
                return index;
            }
            if (Chars.equals(key, keys[index])) {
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
            if (Chars.equals(key, lo, hi, cs, 0, cs.length())) {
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

    /**
     * Moves entry from one index to another.
     *
     * @param from the source index
     * @param to   the destination index
     */
    abstract protected void move(int from, int to);

    /**
     * Empties the keys and gives them back the capacity the set was created with. It leaves alone what a subclass keeps
     * alongside the keys, which the subclass gives back itself, see {@link Trimmable#restoreInitialCapacity()}.
     */
    protected final void restoreInitialKeys() {
        free = capacity = initialCapacity;
        final int len = Numbers.ceilPow2((int) (capacity / loadFactor));
        keys = new CharSequence[len];
        mask = len - 1;
    }
}
