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

package io.questdb.griffin.batch;

import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.ObjIntHashMap;

/**
 * The distinct owners of the storage that a holder of batches reads, each counted once however many of its references
 * read it: an owner's references, the capacity it had when the first of them came, which the tally counts until the
 * last leaves, and a tag its holder gives it then. An owner keeps its entry while the tally lives, so an entry stays
 * valid when its last reference leaves and a later first reference reuses it.
 */
final class OwnerTally {
    private final LongList capacities = new LongList();
    private final IntList counts = new IntList();
    private final ObjIntHashMap<BufferOwner> entries = new ObjIntHashMap<>();
    private final IntList tags = new IntList();
    // the capacity of the owners that references read
    private long capacity;

    /**
     * Counts a reference to {@code owner}. The first reference records the owner's capacity and {@code tag}, and
     * returns the owner's entry; any other returns -1.
     */
    int add(BufferOwner owner, int tag) {
        final int keyIndex = entries.keyIndex(owner);
        final int entry;
        if (keyIndex >= 0) {
            entry = counts.size();
            entries.putAt(keyIndex, owner, entry);
            counts.add(0);
            capacities.add(0);
            tags.add(0);
        } else {
            entry = entries.valueAt(keyIndex);
        }
        final int count = counts.getQuick(entry);
        counts.setQuick(entry, count + 1);
        if (count > 0) {
            return -1;
        }
        final long bytes = owner.getCapacity();
        capacities.setQuick(entry, bytes);
        tags.setQuick(entry, tag);
        capacity += bytes;
        return entry;
    }

    int add(BufferOwner owner) {
        return add(owner, 0);
    }

    /**
     * The capacity of the owners that references read.
     */
    long capacity() {
        return capacity;
    }

    /**
     * The capacity an entry had when its owner's first reference came.
     */
    long capacityOf(int entry) {
        return capacities.getQuick(entry);
    }

    /**
     * The entries the tally made, counted or not, numbered from 0.
     */
    int entryCount() {
        return counts.size();
    }

    /**
     * The entry of {@code owner}, which the tally counts.
     */
    int entryOf(BufferOwner owner) {
        final int entry = entries.get(owner);
        assert entry >= 0 && counts.getQuick(entry) > 0 : "owner is not counted";
        return entry;
    }

    void clear() {
        entries.clear();
        counts.clear();
        capacities.clear();
        tags.clear();
        capacity = 0;
    }

    boolean isCounted(BufferOwner owner) {
        final int entry = entries.get(owner);
        return entry >= 0 && counts.getQuick(entry) > 0;
    }

    boolean isCounted(int entry) {
        return counts.getQuick(entry) > 0;
    }

    /**
     * Counts one reference fewer to {@code owner}, which the tally counts. The last reference takes the owner's capacity
     * off the tally and returns the owner's entry; any other returns -1.
     */
    int remove(BufferOwner owner) {
        final int entry = entries.get(owner);
        assert entry >= 0 && counts.getQuick(entry) > 0 : "owner is not counted";
        final int count = counts.getQuick(entry) - 1;
        counts.setQuick(entry, count);
        if (count > 0) {
            return -1;
        }
        capacity -= capacities.getQuick(entry);
        return entry;
    }

    void setTag(int entry, int tag) {
        tags.setQuick(entry, tag);
    }

    int tagOf(int entry) {
        return tags.getQuick(entry);
    }
}
