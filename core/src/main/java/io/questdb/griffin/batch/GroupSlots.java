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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.map.OrderedMap;
import io.questdb.cairo.map.Unordered4Map;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.std.DirectLongList;
import io.questdb.std.Hash;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Stable slots for an ordered partitioned aggregate. Each value in the serial key directory contains its partition
 * and its index within that partition. Growing or rehashing the directory moves no aggregate state. The owner
 * allocates and resolves slots before dispatch. During each dispatch only one worker writes each partition's pages.
 */
final class GroupSlots implements QuietCloseable {
    // Each cache entry is the exact key and its slot plus one. It borrows one batch of the owner's output scratch.
    private static final int CACHE_ENTRIES = BatchRuntime.BATCH_ROW_COUNT / 2;
    private static final int CACHE_SHIFT = Numbers.msb(CACHE_ENTRIES);
    private static final int TAG = MemoryTag.NATIVE_GROUP_BY_FUNCTION;
    private final long[] counts;
    private final int directKeyColumn;
    private final int directKeyType;
    private final GroupStore.KeyedGroups directory;
    private final @Nullable Unordered4Map intDirectory;
    private final long pageBytes;
    private final int pageShift;
    private final DirectLongList[] pages;
    private final int partitionBits;
    private final long partitionMask;
    private final long slotMask;
    private final long stride;
    private @Nullable DirectLongList cachedSlots;
    private int groupsBeforeCacheFills;
    // For a small SUM(DOUBLE) the directory value holds the sum itself in place of a slot id.
    private int sumColumn = -1;
    // An insertion-ordered map emits each partition's local slots in increasing order.
    private @Nullable long[] completedPages;
    private @Nullable long[] releasedPages;
    private @Nullable MemoryTracker tracker;

    GroupSlots(int partitionCount, int stateSize, GroupStore.KeyedGroups directory, int directKeyColumn, int directKeyType) {
        this.directory = directory;
        intDirectory = directKeyType == ColumnType.INT ? directory.intDirectory() : null;
        this.directKeyColumn = directKeyColumn;
        this.directKeyType = directKeyType;
        partitionBits = Numbers.msb(Numbers.ceilPow2(partitionCount));
        partitionMask = (1L << partitionBits) - 1;
        stride = (Math.max(1L, stateSize) + 7) & ~7L;
        // Keep the first allocation small for low-cardinality groups. Large states occupy their own page.
        pageShift = Numbers.msb((int) Math.max(1, 4096 / stride));
        slotMask = (1L << pageShift) - 1;
        pageBytes = stride << pageShift;
        counts = new long[partitionCount];
        pages = new DirectLongList[partitionCount];
        for (int i = 0; i < partitionCount; i++) {
            pages[i] = new DirectLongList(1, TAG, true);
        }
    }

    @Override
    public void close() {
        for (int p = 0; p < pages.length; p++) {
            final DirectLongList partition = pages[p];
            for (long i = 0, n = partition.size(); i < n; i++) {
                Unsafe.free(partition.get(i), pageBytes, TAG, tracker);
            }
            partition.close();
            counts[p] = 0;
        }
        sumColumn = -1;
        completedPages = null;
        releasedPages = null;
        cachedSlots = null;
        tracker = null;
    }

    boolean hasLongKey() {
        return directKeyType == ColumnType.LONG;
    }

    boolean holdsSums() {
        return sumColumn >= 0;
    }

    void useSums(int column) {
        assert hasLongKey() && stride == Long.BYTES;
        sumColumn = column;
    }

    /**
     * Update each value before the next lookup can move it. Keeping the usual insertion and resize order also
     * preserves the order of the groups. The sums are those of the SumDouble kernel.
     */
    void addSums(BatchView input) {
        final long keys = numericKeyAddress(input);
        final long values = input.getColumn(sumColumn).contiguousAddress(3);
        assert keys != 0 && values != 0;
        for (int row = 0, n = input.getRowCount(); row < n; row++) {
            final long key = Unsafe.getLong(keys + ((long) row << 3));
            final double value = Unsafe.getDouble(values + ((long) row << 3));
            final MapValue group = directory.keyOf(key).createValue();
            if (group.isNew()) {
                group.putDouble(0, Double.isNaN(value) ? Double.NaN : value);
            } else if (!Double.isNaN(value)) {
                group.putDouble(0, GroupByUtils.sumDouble(group.getDouble(0), value));
            }
        }
    }

    /**
     * Turns the {@code count} sums of {@link #addSums} at {@code sums} into results, as the kernel finishes them: a NULL
     * is the plain NaN, whatever NaN the sum is.
     */
    static void finishSums(long sums, int count) {
        for (long at = sums, hi = sums + ((long) count << 3); at < hi; at += Double.BYTES) {
            final double sum = Unsafe.getDouble(at);
            Unsafe.putDouble(at, Double.isNaN(sum) ? Double.NaN : sum);
        }
    }

    long addressOf(long slot) {
        final long local = slot >>> partitionBits;
        return pages[(int) (slot & partitionMask)].get(local >>> pageShift) + (local & slotMask) * stride;
    }

    void open(MemoryTracker tracker, DirectLongList outputStates) {
        if (holdsSums()) {
            return;
        }
        if (tracker != null && tracker.hasLimit() && directory.orderedDirectory() != null) {
            completedPages = new long[pages.length];
            releasedPages = new long[pages.length];
        }
        if (hasNumericKey()) {
            // No output row is emitted while partitions consume input. emit() clears this scratch before reading its groups.
            assert outputStates.getCapacity() >= 2L * CACHE_ENTRIES;
            outputStates.zero();
            cachedSlots = outputStates;
            groupsBeforeCacheFills = CACHE_ENTRIES;
        }
        this.tracker = tracker;
        for (DirectLongList partition : pages) {
            partition.setMemoryTracker(tracker);
            partition.reopen();
        }
    }

    /**
     * Repeated single INT and LONG keys retain stable slot ids across directory growth. Each first occurrence still
     * inserts into the authoritative map in input order. High-cardinality and other keys use the ordinary directory.
     */
    long resolve(Record row) {
        final DirectLongList cache = cachedSlots;
        if (cache == null) {
            return resolve(directory.keyOf(row));
        }
        final long value = directKeyType == ColumnType.INT ? row.getInt(directKeyColumn) : row.getLong(directKeyColumn);
        int index = cacheIndex(value);
        final long prior = cachedSlot(cache, index, value);
        if (prior >= 0) {
            return prior;
        }
        final long resolved = resolve(directory.keyOf(value));
        if (resolved < 0 && --groupsBeforeCacheFills < 0) {
            cachedSlots = null;
        } else {
            // Keep both keys when their primary buckets coincide. The alternate bucket uses the other half of the same storage.
            if (cache.get(index + 1) != 0) {
                index ^= CACHE_ENTRIES;
            }
            cache.set(index, value);
            cache.set(index + 1, (resolved < 0 ? ~resolved : resolved) + 1);
        }
        return resolved;
    }

    long resolveNumeric(OrderedMap map, long column, int row, int capacity, long slot) {
        final long key = directKeyType == ColumnType.INT ? Unsafe.getInt(column + ((long) row << 2))
                : Unsafe.getLong(column + ((long) row << 3));
        final long hash = Hash.hashLong64(key);
        return resolveValue(hash, map.createNumericValue(key, hash, capacity, slot));
    }

    boolean canReleaseOutputPages() {
        return completedPages != null;
    }

    boolean canProbeNumericKeys() {
        return cachedSlots != null || intDirectory != null || hasNumericKey() && directory.orderedDirectory() != null;
    }

    /** The large directory to probe during the phase in which the owner suspends inserts. */
    @Nullable OrderedMap probeMap() {
        return cachedSlots == null ? directory.orderedDirectory() : null;
    }

    long getGroupCount() {
        return directory.getGroupCount();
    }

    boolean hasNumericKey() {
        return directKeyType == ColumnType.INT || directKeyType == ColumnType.LONG;
    }

    int keyBytes(BatchView input) {
        return input.getRowCount() << (directKeyType == ColumnType.INT ? 2 : 3);
    }

    long numericKeyAddress(BatchView input) {
        return input.getColumn(directKeyColumn).contiguousAddress(directKeyType == ColumnType.INT ? 2 : 3);
    }

    /**
     * A preparer reads the small cache or its own read-only view of the directory. A miss leaves registration to the owner.
     * When the column is mapped, the preparer's record already points at the requested row.
     */
    long probeNumeric(BatchRecord record, long column, int row, @Nullable OrderedMap.ProbeView probe) {
        final long value;
        if (column != 0) {
            value = directKeyType == ColumnType.INT ? Unsafe.getInt(column + ((long) row << 2)) : Unsafe.getLong(column + ((long) row << 3));
        } else {
            value = directKeyType == ColumnType.INT ? record.getInt(directKeyColumn) : record.getLong(directKeyColumn);
        }
        if (probe != null) {
            final long address = probe.findNumericValueAddress(value);
            return address == 0 ? -1 : Unsafe.getLong(address);
        }
        if (cachedSlots == null) {
            final long address = intDirectory.findValueAddress((int) value);
            return address == 0 ? -1 : Unsafe.getLong(address);
        }
        return cachedSlot(cachedSlots, cacheIndex(value), value);
    }

    private static int cacheIndex(long value) {
        // Spread consecutive keys as well as successive multiples of the cache size over the buckets.
        final int hash = (int) (value ^ (value >>> 32));
        return ((hash ^ (hash >>> CACHE_SHIFT)) & (CACHE_ENTRIES - 1)) * 2;
    }

    private static long cachedSlot(DirectLongList cache, int index, long value) {
        final long prior = cache.get(index + 1);
        if (prior != 0 && cache.get(index) == value) {
            return prior - 1;
        }
        final int alternate = index ^ CACHE_ENTRIES;
        final long second = cache.get(alternate + 1);
        return second != 0 && cache.get(alternate) == value ? second - 1 : -1;
    }

    /**
     * Resolves the key into these slots, using its one hash for both the directory probe and partition. The complement
     * marks a group's first row; real slot ids are nonnegative.
     */
    private long resolve(MapKey key) {
        key.commit();
        final long hash = key.hash();
        return resolveValue(hash, key.createValue(hash));
    }

    private long resolveValue(long hash, MapValue value) {
        if (!value.isNew()) {
            return value.getLong(0);
        }
        final int p = BatchKeyPartitions.partitionOf(hash, pages.length);
        final long local = counts[p];
        if ((local & slotMask) == 0) {
            final DirectLongList partition = pages[p];
            // A failed allocation leaves no unowned page, and an execution that fails discards the directory.
            partition.ensureCapacity(1);
            partition.add(Unsafe.malloc(pageBytes, TAG, tracker));
        }
        counts[p] = local + 1;
        final long slot = (local << partitionBits) | p;
        value.putLong(0, slot);
        return ~slot;
    }

    /** A completed page stays live until all columns of this output batch have finished reading it. */
    long outputAddress(long slot) {
        final long local = slot >>> partitionBits;
        final int partition = partitionOf(slot);
        final long page = local >>> pageShift;
        final long index = local & slotMask;
        if (index == slotMask || local + 1 == counts[partition]) {
            completedPages[partition] = page + 1;
        }
        final long address = pages[partition].get(page);
        assert address != 0 : "a result page stays live through its last group";
        return address + index * stride;
    }

    void releaseOutputPages() {
        for (int p = 0; p < pages.length; p++) {
            final DirectLongList partition = pages[p];
            for (long i = releasedPages[p]; i < completedPages[p]; i++) {
                partition.set(i, Unsafe.free(partition.get(i), pageBytes, TAG, tracker));
            }
            releasedPages[p] = completedPages[p];
        }
    }

    int partitionOf(long slot) {
        return (int) (slot & partitionMask);
    }
}
