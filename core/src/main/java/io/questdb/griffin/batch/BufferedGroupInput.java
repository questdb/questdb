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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.map.OrderedMap;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;

/**
 * Leases adjacent published batches while their partition updates run. Each preparer radix-scatters one batch into
 * disjoint spans of row indexes and state addresses. It probes the fixed-key cache or the read-only map. The owner registers
 * misses in original batch and row order, then each partition sees its spans in that same order.
 */
final class BufferedGroupInput implements QuietCloseable, QueryBudget.SpareHolder {
    private static final int LOOKUP_BATCHES = 16;
    private static final int MAX_BATCHES = 2 * LOOKUP_BATCHES;
    private static final int BATCH_ROWS = BatchRuntime.BATCH_ROW_COUNT;
    private static final int TAG = MemoryTag.NATIVE_GROUP_BY_FUNCTION;
    private final DirectLongList addresses = new DirectLongList(0, TAG, true);
    private final int columnCount;
    // Row offsets in the observed key cycle, and each partition's end within its whole cycles of template rows.
    private final int[] cycleOffsets = new int[MAX_BATCHES];
    private final int[] cyclePartitionEnds;
    private final int[] ends;
    private final boolean[] hasNew = new boolean[MAX_BATCHES];
    private final BatchLease[] leases = new BatchLease[MAX_BATCHES];
    private final int partitionCount;
    private final BatchPartitionTasks preparers;
    private final BatchRecord[] records = new BatchRecord[MAX_BATCHES];
    private final boolean[] resolved = new boolean[MAX_BATCHES];
    private final DirectIntList rows = new DirectIntList(0, TAG, true);
    private final DirectLongList slotsByRow = new DirectLongList(0, TAG, true);
    private final QueryBudget.Handle spare = new QueryBudget.Handle(this);
    private final int[] writes;
    private boolean busy;
    private int count;
    private int cycleBlockRows;
    private int cyclePeriod;
    private int nextCycleOffset;
    private int firstHeld;
    private int lastKeyBytes;
    private @Nullable MemoryTracker limitedTracker;
    private OwnerTally owners;
    private @Nullable OrderedMap.ProbeView[] probes;
    private boolean probingDirectory;
    private @Nullable MemoryTracker tracker;
    private GroupSlots slots;
    private int templateBatch;
    private int templateRows;
    private boolean usingCycle;

    BufferedGroupInput(int partitions, int columns) {
        this.partitionCount = partitions;
        cyclePartitionEnds = new int[partitions];
        ends = new int[MAX_BATCHES * partitions];
        writes = new int[ends.length];
        columnCount = columns;
        preparers = new BatchPartitionTasks(partitions, this::probeBatch);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        for (int i = 0; i < MAX_BATCHES; i++) {
            failure = Misc.freeBestEffort(failure, leases[i]);
            failure = Misc.freeBestEffort(failure, records[i]);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public synchronized long freeSpare(long bytes) {
        final long capacity = getSpareBytes();
        if (capacity > 0) {
            freeScratch();
        }
        return capacity;
    }

    @Override
    public synchronized long getSpareBytes() {
        return busy ? 0 : scratchBytes();
    }

    /** A reclaim can free scratch again once the owner has finished with these inputs. */
    void beginUse() {
        if (limitedTracker != null) {
            synchronized (this) {
                busy = true;
            }
        }
    }

    boolean canTakeMore() {
        // A verified rotation reuses its scatter. It can amortize a dispatch across more ready inputs.
        final int maxBatches = usingCycle ? MAX_BATCHES : LOOKUP_BATCHES;
        return count < maxBatches && (limitedTracker == null || fits(scratchForRows((count + 1) * BATCH_ROWS)));
    }

    void endUse() {
        if (limitedTracker != null) {
            synchronized (this) {
                busy = false;
            }
        }
    }

    int count() {
        return count;
    }

    BatchView get(int batch) {
        return leases[batch].getView();
    }

    boolean hasPartition(int partition) {
        if (usingCycle) {
            return cyclePartitionEnds[partition] > start(templateBatch, partition);
        }
        for (int i = 0; i < count; i++) {
            if (ends[i * partitionCount + partition] > start(i, partition)) {
                return true;
            }
        }
        return false;
    }

    /** Returns the number already updated from a rotated span, or -1 when the worker must update this selection. */
    int loadOrUpdate(int batch, int partition, BatchMapping selection, AggregateKernelSet kernels) {
        if (usingCycle) {
            return loadRotated(batch, partition, selection, kernels);
        }
        final int lo = start(batch, partition);
        final int n = ends[batch * partitionCount + partition] - lo;
        selection.clear();
        kernels.beginBatch(n);
        if (n > 0) {
            selection.ensureCapacity(n);
            selection.setPos(n);
            Vect.memcpy(selection.getAddress(), rows.getAddress() + ((long) lo << 2), (long) n << 2);
            if (hasNew[batch]) {
                for (int i = 0; i < n; i++) {
                    final long encoded = addresses.get(lo + i);
                    kernels.setSlot(i, encoded < 0 ? ~encoded : encoded, encoded < 0);
                }
            } else {
                Vect.memcpy(kernels.rowStates().getAddress(), addresses.getAddress() + ((long) lo << 3), (long) n << 3);
            }
        }
        return -1;
    }

    boolean canCountCopies(AggregateKernelSet kernels) {
        if (count < 2 || !kernels.hasRowCount()) {
            return false;
        }
        for (int i = 0; i < count; i++) {
            if (!kernels.canUpdateExisting(get(i))) {
                return false;
            }
        }
        return true;
    }

    void open(SqlExecutionContext context) {
        tracker = context.getMemoryTracker();
        slotsByRow.setMemoryTracker(tracker);
        rows.setMemoryTracker(tracker);
        addresses.setMemoryTracker(tracker);
        if (tracker != null && tracker.hasLimit()) {
            limitedTracker = tracker;
            if (owners == null) {
                owners = new OwnerTally();
            }
            if (spare.getBudget() == null) {
                tracker.getBudget().register(spare);
            }
        }
        preparers.open(context);
    }

    /** Whether every retained key column has the same bytes as the last batch whose row and state mappings the workers hold. */
    boolean repeatsKeys(GroupSlots slots) {
        if (usingCycle || lastKeyBytes == 0) {
            return false;
        }
        for (int i = 0; i < count; i++) {
            final BatchView batch = get(i);
            if (slots.keyBytes(batch) != lastKeyBytes) {
                return false;
            }
            final long column = slots.numericKeyAddress(batch);
            if (column == 0 || !Vect.memeq(column, slotsByRow.getAddress(), lastKeyBytes)) {
                return false;
            }
        }
        return true;
    }

    synchronized void forgetKeys() {
        lastKeyBytes = 0;
        templateRows = 0;
        cyclePeriod = 0;
        usingCycle = false;
    }

    void rememberKeys(GroupSlots slots) {
        if (usingCycle) {
            // The scatter still describes the template. The workers now hold selections rotated from it.
            return;
        }
        final BatchView batch = get(count - 1);
        final long column = slots.numericKeyAddress(batch);
        lastKeyBytes = column == 0 ? 0 : slots.keyBytes(batch);
        if (lastKeyBytes > 0) {
            // The scatter has consumed these slot ids. Reuse its storage for the exact input keys.
            final int longs = (lastKeyBytes + 7) >>> 3;
            if (slotsByRow.getCapacity() < longs) {
                if (limitedTracker != null && !fits((long) Numbers.ceilPow2(longs) * Long.BYTES)) {
                    forgetKeys();
                    return;
                }
                try {
                    slotsByRow.setCapacity(Numbers.ceilPow2(longs));
                } catch (CairoException e) {
                    if (limitedTracker == null || !e.isOutOfMemory()) {
                        throw e;
                    }
                    freeScratch();
                    return;
                }
            }
            Vect.memcpy(slotsByRow.getAddress(), column, lastKeyBytes);
        }
    }

    boolean tryPrepare(GroupSlots slots) {
        if (matchesRotation(slots)) {
            usingCycle = true;
            return true;
        }
        forgetKeys();
        if (count == 1) {
            return false;
        }
        this.slots = slots;
        final int size = (count - 1) * BATCH_ROWS + get(count - 1).getRowCount();
        if (limitedTracker != null && !fits(scratchForRows(size))) {
            return false;
        }
        final int taskCount = preparers.taskCount(count, 0);
        final OrderedMap map = slots.probeMap();
        probingDirectory = map != null;
        try {
            if (map != null) {
                if (limitedTracker == null) {
                    map.tryCompactNumericKeys();
                }
                bindProbes(map, taskCount);
                if (limitedTracker != null && !fits(scratchForRows(size))) {
                    return false;
                }
            }
            if (addresses.getCapacity() < size) {
                final int capacity = Numbers.ceilPow2(size);
                slotsByRow.setCapacity(capacity);
                rows.setCapacity(capacity);
                addresses.setCapacity(capacity);
            }
        } catch (CairoException e) {
            if (limitedTracker == null || !e.isOutOfMemory()) {
                throw e;
            }
            return false;
        }
        slotsByRow.setPos(size);
        rows.setPos(size);
        addresses.setPos(size);
        preparers.run(count, taskCount);
        for (int batch = 0; batch < count; batch++) {
            if (!resolved[batch]) {
                // A new key may grow the directory. Give back speculative scratch before the ordinary ordered update.
                if (limitedTracker != null) {
                    return false;
                }
                prepareBatch(batch, true, null);
            }
        }
        templateBatch = count - 1;
        templateRows = get(templateBatch).getRowCount();
        return true;
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        if (spare.getBudget() != null) {
            spare.getBudget().unregister(spare);
        }
        forgetKeys();
        preparers.release();
        failure = releaseLeases(failure);
        tracker = null;
        limitedTracker = null;
        failure = releaseProbes(failure);
        failure = Misc.freeBestEffort(failure, slotsByRow);
        failure = Misc.freeBestEffort(failure, rows);
        return Misc.freeBestEffort(failure, addresses);
    }

    @Nullable Throwable releaseLeases(@Nullable Throwable failure) {
        for (int i = firstHeld; i < count; i++) {
            failure = leases[i].releaseOwners(failure);
        }
        firstHeld = 0;
        if (limitedTracker != null) {
            owners.clear();
        }
        count = 0;
        slots = null;
        return failure;
    }

    void releaseConsumed() {
        CairoException.rethrowCleanupFailure(leases[firstHeld++].releaseOwners(null));
    }

    void releaseForRegistration() {
        if (limitedTracker != null) {
            freeScratch();
        }
    }

    void retain(BatchView batch) {
        // Count the lease before a retain that might acquire only some of its owners.
        if (leases[count] == null) {
            records[count] = new BatchRecord();
            leases[count] = new BatchLease(null, columnCount);
        }
        final BatchLease lease = leases[count++];
        lease.accept(batch);
        if (limitedTracker != null) {
            final ObjList<BufferOwner> held = lease.getStorageOwners();
            for (int i = 0, n = held.size(); i < n; i++) {
                owners.add(held.getQuick(i));
            }
        }
    }

    /** Each task owns its staging key and value flyweight. Rebind after any intervening owner insert or map resize. */
    private void bindProbes(OrderedMap map, int taskCount) {
        if (probes == null) {
            probes = new OrderedMap.ProbeView[partitionCount];
        }
        for (int i = 0; i < taskCount; i++) {
            OrderedMap.ProbeView probe = probes[i];
            if (probe == null) {
                probes[i] = probe = new OrderedMap.ProbeView();
            }
            probe.setMemoryTracker(tracker);
            probe.of(map);
        }
    }

    private int firstRowAtOrAfter(int lo, int hi, int row) {
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (rows.get(mid) < row) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private boolean fits(long scratch) {
        assert limitedTracker != null;
        final long limit = limitedTracker.getEffectiveLimit();
        if (limit == 0) {
            return true;
        }
        final long batchShare = limitedTracker.getBudget().getBatchByteLimit();
        final long free = Math.min(limit, Math.max(0, limitedTracker.getAvailableBytes()));
        // The upstream buffers share the writers' allowance. Idle partition scratch can be reclaimed independently.
        final long pinned = owners.capacity();
        final long share = Math.min(limit / 8, (free + scratchBytes()) / 2);
        return pinned <= (batchShare > 0 ? batchShare : limit / 8) && scratch + probeBytes() + pinned <= share;
    }

    private void freeScratch() {
        forgetKeys();
        slotsByRow.close();
        rows.close();
        addresses.close();
        CairoException.rethrowCleanupFailure(releaseProbes(null));
    }

    /**
     * Updates directly from existing states when the kernels can read an indexed span. Otherwise copies the
     * partition selection. The first and last ranges can be partial, and only the row numbers change.
     */
    private int loadRotated(int batch, int partition, BatchMapping selection, AggregateKernelSet kernels) {
        final BatchView input = get(batch);
        final int from = cycleOffsets[batch];
        final int rowCount = input.getRowCount();
        final int to = from + rowCount;
        final int lo = start(templateBatch, partition);
        final int hi = cyclePartitionEnds[partition];
        int first = firstRowAtOrAfter(lo, hi, from);
        final int last = firstRowAtOrAfter(lo, hi, to % cycleBlockRows);
        final int selected = (to / cycleBlockRows) * (hi - lo) + last - first;
        final boolean direct = kernels.canUpdateExisting(input);
        if (!direct) {
            kernels.beginBatch(selected);
            selection.clear();
            selection.ensureCapacity(selected);
            selection.setPos(selected);
        }
        if (selected == 0) {
            return direct ? 0 : -1;
        }
        final long states = kernels.rowStates().getAddress();
        int offset = from;
        int written = 0;
        for (int row = 0; row < rowCount; ) {
            final int stop = Math.min(cycleBlockRows, offset + rowCount - row);
            final int n = (stop == cycleBlockRows ? hi : last) - first;
            final int delta = row - offset;
            if (n > 0) {
                final long spanStates = addresses.getAddress() + ((long) first << 3);
                if (direct) {
                    kernels.updateExisting(input, rows.getAddress() + ((long) first << 2), delta, spanStates, n, 1);
                } else {
                    for (int i = 0; i < n; i++) {
                        selection.set(written + i, rows.get(first + i) + delta);
                    }
                    Vect.memcpy(states + ((long) written << 3), spanStates, (long) n << 3);
                }
                written += n;
            }
            row += stop - offset;
            offset = 0;
            first = lo;
        }
        assert written == selected;
        return direct ? selected : -1;
    }

    /**
     * A previous complete scatter supplies the mappings of all rows of an observed cycle. Check every incoming key
     * before publishing any rotated mapping. A changed key, mapped view or ragged template can go through lookup.
     */
    private boolean matchesRotation(GroupSlots slots) {
        if (templateRows < 2 || lastKeyBytes == 0) {
            return false;
        }
        final long keys = slotsByRow.getAddress();
        final int shift = lastKeyBytes == templateRows * Long.BYTES ? 3 : 2;
        if (cyclePeriod == 0) {
            final long first = shift == 3 ? Unsafe.getLong(keys) : Unsafe.getInt(keys);
            int period = 1;
            while (period < templateRows) {
                final long at = keys + ((long) period << shift);
                if ((shift == 3 ? Unsafe.getLong(at) : Unsafe.getInt(at)) == first) {
                    break;
                }
                period++;
            }
            // When full batches align to the period the workers already retain an exact selection for them.
            if (period == templateRows || BATCH_ROWS % period == 0
                    || !Vect.memeq(keys, keys + ((long) period << shift), (long) (templateRows - period) << shift)) {
                return false;
            }
            cyclePeriod = period;
            cycleBlockRows = templateRows / period * period;
            for (int p = 0; p < partitionCount; p++) {
                cyclePartitionEnds[p] = firstRowAtOrAfter(start(templateBatch, p), ends[templateBatch * partitionCount + p], cycleBlockRows);
            }
            nextCycleOffset = templateRows % period;
        }
        int offset = nextCycleOffset;
        for (int batch = 0; batch < count; batch++) {
            final BatchView input = get(batch);
            final long column = slots.numericKeyAddress(input);
            final int rowCount = input.getRowCount();
            if (column == 0 || rowCount > templateRows) {
                return false;
            }
            cycleOffsets[batch] = offset;
            for (int row = 0; row < rowCount; ) {
                final int n = Math.min(rowCount - row, templateRows - offset);
                if (!Vect.memeq(column + ((long) row << shift), keys + ((long) offset << shift), (long) n << shift)) {
                    return false;
                }
                row += n;
                offset = (offset + n) % cyclePeriod;
            }
        }
        nextCycleOffset = offset;
        return true;
    }

    private long probeBytes() {
        long bytes = 0;
        if (probes != null) {
            for (OrderedMap.ProbeView probe : probes) {
                if (probe != null) {
                    bytes += probe.getSizeInBytes();
                }
            }
        }
        return bytes;
    }

    private @Nullable Throwable releaseProbes(@Nullable Throwable failure) {
        if (probes != null) {
            for (OrderedMap.ProbeView probe : probes) {
                failure = Misc.freeBestEffort(failure, probe);
            }
        }
        probingDirectory = false;
        return failure;
    }

    private long scratchBytes() {
        return (slotsByRow.getCapacity() + addresses.getCapacity()) * Long.BYTES + rows.getCapacity() * Integer.BYTES + probeBytes();
    }

    private static long scratchForRows(int rows) {
        // The slot id, row index and state address have independent native lists with power-of-two capacities.
        return (long) Numbers.ceilPow2(rows) * (2 * Long.BYTES + Integer.BYTES);
    }

    private void prepareBatch(int batch, boolean insert, @Nullable OrderedMap.ProbeView probe) {
        final BatchView input = get(batch);
        final int rowCount = input.getRowCount();
        final int first = batch * BATCH_ROWS;
        final int distributions = batch * partitionCount;
        final BatchRecord record = records[batch];
        record.of(input);
        final long column = slots.numericKeyAddress(input);
        final OrderedMap registration = insert && column != 0 ? slots.probeMap() : null;
        final int initialCapacity = registration == null ? 0 : registration.getKeyCapacity();
        final long initialSlots = addresses.getAddress() + ((long) first << 3);
        if (registration != null) {
            registration.readNumericSlots(column, rowCount, initialSlots);
        }
        resolved[batch] = false;
        hasNew[batch] = false;
        Arrays.fill(ends, distributions, distributions + partitionCount, 0);
        for (int row = 0; row < rowCount; row++) {
            final long encoded;
            if (insert) {
                if (registration != null) {
                    final long slot = Unsafe.getLong(initialSlots + ((long) row << 3));
                    encoded = slots.resolveNumeric(registration, column, row, initialCapacity, slot);
                } else {
                    record.setRow(row);
                    encoded = slots.resolve(record);
                }
                hasNew[batch] |= encoded < 0;
            } else {
                if (column == 0) {
                    record.setRow(row);
                }
                encoded = slots.probeNumeric(record, column, row, probe);
                if (encoded < 0) {
                    return;
                }
            }
            slotsByRow.set(first + row, encoded);
            final long slot = encoded < 0 ? ~encoded : encoded;
            ends[distributions + slots.partitionOf(slot)]++;
        }

        int next = first;
        for (int p = distributions; p < distributions + partitionCount; p++) {
            writes[p] = next;
            next += ends[p];
            ends[p] = next;
        }
        for (int row = 0; row < rowCount; row++) {
            final long encoded = slotsByRow.get(first + row);
            final long slot = encoded < 0 ? ~encoded : encoded;
            final int dest = writes[distributions + slots.partitionOf(slot)]++;
            final long address = slots.addressOf(slot);
            rows.set(dest, row);
            addresses.set(dest, encoded < 0 ? ~address : address);
        }
        resolved[batch] = true;
    }

    private void probeBatch(int batch, int task) {
        preparers.breaker(task).statefulThrowExceptionIfTrippedTimeThrottled();
        prepareBatch(batch, false, probingDirectory ? probes[task] : null);
    }

    private int start(int batch, int partition) {
        return partition == 0 ? batch * BATCH_ROWS : ends[batch * partitionCount + partition - 1];
    }
}
