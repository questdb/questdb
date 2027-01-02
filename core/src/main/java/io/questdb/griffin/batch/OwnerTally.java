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
import io.questdb.std.LongIntHashMap;
import io.questdb.std.LongList;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The distinct owners of the storage that a holder of batches reads, each counted once however many of its references
 * read it, and the {@link BufferOwner#getSharedPages pages} that owners share, each counted once however many of them keep
 * it. An owner or a page has an entry: its references, the capacity it had when the first of them came, which the tally
 * counts until the last leaves, and a tag its holder gives it then. A page may outlive the owner that brought its tag.
 * <p>
 * An owner that a driver {@link BufferOwner#isHeldByDriver holds} until its morsel ends counts apart, under the complement
 * of the tag, as the references alone keep it only from then on.
 */
public final class OwnerTally {
    // compact list of active entry indices (counts > 0) so moveTag/getHeldBytes scan only live entries
    private final IntList activeEntries = new IntList();
    // position of each entry in activeEntries, or -1 when inactive
    private final IntList activePos = new IntList();
    private final LongList capacities = new LongList();
    private final IntList counts = new IntList();
    // see remove
    private final LongList freed = new LongList();
    // the entry of an owner stays while the tally lives, as owners come again
    private final ObjIntHashMap<BufferOwner> entries = new ObjIntHashMap<>();
    // the entries of pages that no owner keeps any more, for other pages
    private final IntList freeEntries = new IntList();
    // by the address of a page
    private final LongIntHashMap pageEntries = new LongIntHashMap();
    private final IntList tags = new IntList();
    // the capacity of the owners that references read, and of their pages
    private long capacity;
    // tracks whether begin() recorded any zero-byte entry, so zero-byte slots still move tags
    private boolean hasZeroCapacity;
    // the capacity of the owners that count apart
    private long heldCapacity;

    /**
     * Counts a reference to {@code owner}, with {@code tag} when it is the first, and returns the bytes that nothing counted
     * before, 0 for an owner that counts apart.
     */
    public long add(BufferOwner owner, int tag) {
        assert tag >= 0;
        final int keyIndex = entries.keyIndex(owner);
        final int entry;
        if (keyIndex >= 0) {
            entry = newEntry();
            entries.putAt(keyIndex, owner, entry);
        } else {
            entry = entries.valueAt(keyIndex);
        }
        final int count = counts.getQuick(entry);
        counts.setQuick(entry, count + 1);
        if (count > 0) {
            return 0;
        }
        long own = owner.getCapacity();
        if (owner.isHeldByDriver()) {
            final LongList sharedPages = owner.getSharedPages();
            assert sharedPages == null || sharedPages.size() == 0;
            begin(entry, own, ~tag);
            heldCapacity += own;
            return 0;
        }
        long bytes = 0;
        final LongList pages = owner.getSharedPages();
        for (int i = 0, n = pages != null ? pages.size() : 0; i < n; i += 2) {
            final long pageCapacity = pages.getQuick(i + 1);
            own -= pageCapacity;
            bytes += addPage(pages.getQuick(i), pageCapacity, tag);
        }
        begin(entry, own, tag);
        bytes += own;
        capacity += bytes;
        return bytes;
    }

    /**
     * Counts a reference to each of {@code owners}, see {@link #add(BufferOwner, int)}.
     */
    public long add(ObjList<BufferOwner> owners, int tag) {
        long bytes = 0;
        for (int i = 0, n = owners.size(); i < n; i++) {
            bytes += add(owners.getQuick(i), tag);
        }
        return bytes;
    }

    public void clear() {
        entries.clear();
        pageEntries.clear();
        freeEntries.clear();
        activeEntries.clear();
        activePos.clear();
        counts.clear();
        capacities.clear();
        tags.clear();
        capacity = heldCapacity = 0;
        hasZeroCapacity = false;
    }

    /**
     * Number of live owners and shared pages currently tracked with a positive reference count.
     */
    public int getActiveEntryCount() {
        return activeEntries.size();
    }

    /**
     * The capacity of the owners that references read, and of their pages, but for the owners that count apart.
     */
    public long getCapacity() {
        return capacity;
    }

    /**
     * The bytes of the owners that count apart under the complement of {@code tag}.
     */
    public long getHeldBytes(int tag) {
        return moveTag(~tag, ~tag);
    }

    /**
     * The capacity of all owners that references read, and of their pages.
     */
    public long getTotalCapacity() {
        return capacity + heldCapacity;
    }

    /**
     * Returns whether {@link #add} recorded any zero-byte entry since the last {@link #clear()}.
     */
    public boolean hasZeroCapacity() {
        return hasZeroCapacity;
    }

    public boolean isCounted(BufferOwner owner) {
        final int entry = entries.get(owner);
        return entry >= 0 && counts.getQuick(entry) > 0;
    }

    /**
     * Gives the owners and the pages with tag {@code from} the tag {@code to}, and returns their bytes. Owners that counted
     * apart count with the others from then on when {@code to} is no complement.
     */
    public long moveTag(int from, int to) {
        assert from < 0 || to >= 0;
        final int n = activeEntries.size();
        if (n == 0 || (!hasZeroCapacity && (from < 0 ? heldCapacity == 0 : capacity == 0))) {
            return 0;
        }
        long bytes = 0;
        for (int i = 0; i < n; i++) {
            final int entry = activeEntries.getQuick(i);
            if (tags.getQuick(entry) == from) {
                tags.setQuick(entry, to);
                bytes += capacities.getQuick(entry);
            }
        }
        if (from < 0 && to >= 0) {
            heldCapacity -= bytes;
            capacity += bytes;
        }
        return bytes;
    }

    /**
     * Counts one reference fewer to each of {@code owners}, which the tally counts. Returns the tag and the bytes of each
     * owner and page that nothing counts any more, one after the other, in a list that the next call changes. The tag of an
     * owner that counted apart is a complement, which is negative.
     */
    public LongList remove(ObjList<BufferOwner> owners) {
        freed.clear();
        for (int i = 0, n = owners.size(); i < n; i++) {
            final BufferOwner owner = owners.getQuick(i);
            final int entry = entries.get(owner);
            assert entry >= 0 && counts.getQuick(entry) > 0 : "owner is not counted";
            if (release(entry)) {
                removePages(owner.getSharedPages());
            }
        }
        return freed;
    }

    private long addPage(long address, long bytes, int tag) {
        final int keyIndex = pageEntries.keyIndex(address);
        if (keyIndex < 0) {
            counts.increment(pageEntries.valueAt(keyIndex));
            return 0;
        }
        final int freeCount = freeEntries.size();
        final int entry;
        if (freeCount > 0) {
            entry = freeEntries.getQuick(freeCount - 1);
            freeEntries.setPos(freeCount - 1);
        } else {
            entry = newEntry();
        }
        pageEntries.putAt(keyIndex, address, entry);
        counts.setQuick(entry, 1);
        begin(entry, bytes, tag);
        return bytes;
    }

    private void begin(int entry, long bytes, int tag) {
        if (bytes == 0) {
            hasZeroCapacity = true;
        }
        capacities.setQuick(entry, bytes);
        tags.setQuick(entry, tag);
        assert activePos.getQuick(entry) == -1;
        activePos.setQuick(entry, activeEntries.size());
        activeEntries.add(entry);
    }

    private int newEntry() {
        counts.add(0);
        capacities.add(0);
        tags.add(0);
        activePos.add(-1);
        return counts.size() - 1;
    }

    /**
     * Counts one reference fewer to {@code entry}, and returns whether it was the last.
     */
    private boolean release(int entry) {
        final int count = counts.getQuick(entry) - 1;
        counts.setQuick(entry, count);
        if (count > 0) {
            return false;
        }
        final int pos = activePos.getQuick(entry);
        assert pos >= 0;
        final int lastIdx = activeEntries.size() - 1;
        if (pos != lastIdx) {
            final int moved = activeEntries.getQuick(lastIdx);
            activeEntries.setQuick(pos, moved);
            activePos.setQuick(moved, pos);
        }
        activeEntries.setPos(lastIdx);
        activePos.setQuick(entry, -1);
        final long bytes = capacities.getQuick(entry);
        // an int would be the index to insert at
        freed.add((long) tags.getQuick(entry), bytes);
        if (tags.getQuick(entry) < 0) {
            heldCapacity -= bytes;
        } else {
            capacity -= bytes;
        }
        return true;
    }

    private void removePages(@Nullable LongList pages) {
        for (int i = 0, n = pages != null ? pages.size() : 0; i < n; i += 2) {
            final int keyIndex = pageEntries.keyIndex(pages.getQuick(i));
            final int entry = pageEntries.valueAt(keyIndex);
            if (release(entry)) {
                pageEntries.removeAt(keyIndex);
                freeEntries.add(entry);
            }
        }
    }
}
