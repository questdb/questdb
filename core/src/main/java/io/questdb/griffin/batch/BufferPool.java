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
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The buffers that the views of a driver segment, of a pipeline, or of a reader of its own write and publish, kept for
 * reuse between batches: a published batch holds the buffers it reads, which come back after its last release for any
 * view of the pool to write, so a steady stream of batches allocates nothing. Pooled buffers keep their memory, charged
 * to the execution, until the execution ends or, under a memory limit, until a charge of the query needs it, see
 * {@link #freeSpare}; a buffer released after the execution ended is freed. The buffers back in the pool when the
 * execution ends, released after it ends, or freed for a charge, hold nothing but their memory: they stay with the pool
 * without it, and the next execution takes them again, sized for its own rows, so a warm execution makes no buffer of
 * its own. Only the budget calls into the pool holding a lock of its own, so the pool calls the tracker outside its lock
 * while it is registered.
 */
final class BufferPool implements QueryBudget.SpareHolder {
    // the kinds of buffers, see held: the column buffers of each type in columnTypes come after the others
    private static final int KIND_MAPPING = 0;
    private static final int KIND_OUTPUTS = 1;
    private static final int KIND_COLUMNS = 2;
    // the free column buffers of each type in columnTypes
    private final ObjList<ObjList<ColumnAllocation>> columns = new ObjList<>();
    private final IntList columnTypes = new IntList();
    // per kind of buffer: the buffers of this execution that views and batches hold, the most they held at once, and the
    // spent buffers of the kind when the execution opened
    private final IntList held = new IntList();
    private final IntList heldPeaks = new IntList();
    private final ObjList<MappingAllocation> mappings = new ObjList<>();
    // the free memory for the columns the Rust engine computes
    private final ObjList<OutputsAllocation> outputs = new ObjList<>();
    // the registration of the pool's pooled buffers as memory the query keeps for reuse, while an execution under a
    // memory limit runs, see open()
    private final QueryBudget.Handle spareHandle = new QueryBudget.Handle(this);
    // the column buffers of each type in columnTypes, the mappings and the native outputs of earlier executions, whose
    // ends freed their memory, which this execution takes before it makes any
    private final ObjList<ObjList<ColumnAllocation>> spentColumns = new ObjList<>();
    private final ObjList<MappingAllocation> spentMappings = new ObjList<>();
    private final ObjList<OutputsAllocation> spentOutputs = new ObjList<>();
    private final IntList spentAtOpen = new IntList();
    // the buffers the pool made in this execution, for the evidence of where they are
    private int bufferCount;
    // the buffers of columns, native outputs among them, and the mappings the pool made in this execution, where none of
    // an earlier execution stood for them
    private int freshColumnCount;
    private int freshMappingCount;
    // each release ends one; volatile, as a buffer's last holder compares it before it takes the lock
    private volatile long generation;
    // the capacity of the pooled buffers that a charge of the query had the pool free since the execution opened
    private long reclaimedBytes;
    // the capacity of the pooled buffers
    private long spareBytes;
    private @Nullable MemoryTracker tracker;

    BufferPool() {
        for (int kind = 0; kind < KIND_COLUMNS; kind++) {
            addKind();
        }
    }

    /**
     * Frees pooled buffers, the most recently pooled of each type first, until it freed {@code bytes} of their capacity
     * or has none left, and returns the capacity it freed; the freed buffers stay spent, see {@link Allocation#keepSpent}.
     * The budget of the execution calls it holding its lock.
     */
    @Override
    public synchronized long freeSpare(long bytes) {
        if (bytes <= 0) {
            return 0;
        }
        long remaining = bytes;
        for (int i = 0, n = columns.size(); i < n && remaining > 0; i++) {
            remaining -= freeSpare(columns.getQuick(i), remaining);
        }
        if (remaining > 0) {
            remaining -= freeSpare(outputs, remaining);
        }
        if (remaining > 0) {
            remaining -= freeSpare(mappings, remaining);
        }
        return bytes - remaining;
    }

    @Override
    public synchronized long getSpareBytes() {
        return spareBytes;
    }

    void open(@Nullable MemoryTracker tracker) {
        assert spareHandle.getBudget() == null;
        synchronized (this) {
            this.tracker = tracker;
            reclaimedBytes = 0;
            for (int kind = 0, n = held.size(); kind < n; kind++) {
                held.setQuick(kind, 0);
                heldPeaks.setQuick(kind, 0);
                spentAtOpen.setQuick(kind, spentOf(kind).size());
            }
        }
        if (tracker != null && tracker.hasLimit()) {
            tracker.getBudget().register(spareHandle);
        }
    }

    /**
     * Adds to {@code sink} the buffers of this execution that a batch or a view still holds, the capacity of those
     * back in the pool, the capacity a charge of the query had the pool free, the buffers it made, the spent ones it
     * held when it opened, and by how many the most buffers of each kind held at once exceeded the spent ones of the
     * kind: the pool makes a buffer only when none of the kind is back in it or spent, so the buffers it makes are that
     * excess.
     */
    synchronized void readEvidence(ExchangeEvidence sink) {
        int pooledCount = mappings.size() + outputs.size();
        long pooledBytes = capacityOf(mappings) + capacityOf(outputs);
        for (int i = 0, n = columns.size(); i < n; i++) {
            pooledCount += columns.getQuick(i).size();
            pooledBytes += capacityOf(columns.getQuick(i));
        }
        int spent = 0;
        int excess = 0;
        for (int kind = 0, n = held.size(); kind < n; kind++) {
            spent += spentAtOpen.getQuick(kind);
            excess += Math.max(0, heldPeaks.getQuick(kind) - spentAtOpen.getQuick(kind));
        }
        sink.addBuffers(bufferCount - pooledCount, pooledBytes, reclaimedBytes, freshColumnCount, freshMappingCount, spent, excess);
    }

    /**
     * Frees the pooled buffers and ends the execution's use of the pool. The next execution takes the spent buffers,
     * which it sizes for the rows of its own batches.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        final QueryBudget budget = spareHandle.getBudget();
        if (budget != null) {
            budget.unregister(spareHandle);
        }
        synchronized (this) {
            generation++;
            tracker = null;
            failure = spend(outputs, spend(mappings, failure));
            for (int i = 0, n = columns.size(); i < n; i++) {
                failure = spend(columns.getQuick(i), failure);
            }
            bufferCount = 0;
            freshColumnCount = 0;
            freshMappingCount = 0;
            spareBytes = 0;
        }
        return failure;
    }

    synchronized ColumnBuffer takeColumn(int type, int rows) {
        final int index = typeIndex(type);
        final ObjList<ColumnAllocation> free = columns.getQuick(index);
        final ObjList<ColumnAllocation> spent = spentColumns.getQuick(index);
        final ColumnAllocation allocation;
        if (free.size() > 0) {
            allocation = free.popLast();
            spareBytes -= allocation.getCapacity();
            // the pool keeps no buffer's memory past the execution that took it, see release
            assert allocation.buffer.getMemoryTracker() == tracker;
        } else if (spent.size() > 0) {
            allocation = spent.popLast();
            allocation.buffer.reopen(tracker, rows);
            bufferCount++;
        } else {
            allocation = new ColumnAllocation(this, new ColumnBuffer(type, tracker, rows));
            bufferCount++;
            freshColumnCount++;
        }
        take(allocation, KIND_COLUMNS + index);
        return allocation.buffer;
    }

    BatchMapping takeMapping(int rows) {
        final MappingAllocation allocation;
        final boolean isSpent;
        synchronized (this) {
            isSpent = mappings.size() == 0 && spentMappings.size() > 0;
            if (mappings.size() > 0) {
                allocation = mappings.popLast();
                spareBytes -= allocation.getCapacity();
            } else {
                if (isSpent) {
                    allocation = spentMappings.popLast();
                } else {
                    allocation = new MappingAllocation(this, rows);
                    freshMappingCount++;
                }
                // the mapping holds no memory yet, which the tracker would charge
                allocation.mapping.setMemoryTracker(tracker);
                bufferCount++;
            }
            take(allocation, KIND_MAPPING);
        }
        if (isSpent) {
            // the caller's alone, it sizes for its rows outside the lock: its allocation may have the budget free the
            // pooled buffers, see freeSpare
            try {
                allocation.mapping.setCapacity(rows);
            } catch (Throwable th) {
                allocation.release(th);
                throw th;
            }
        }
        return allocation.mapping;
    }

    /**
     * Takes memory for the columns that the Rust engine computes for one view.
     */
    synchronized NativeOutputs takeOutputs() {
        final OutputsAllocation allocation;
        if (outputs.size() > 0) {
            allocation = outputs.popLast();
            spareBytes -= allocation.getCapacity();
        } else {
            if (spentOutputs.size() > 0) {
                allocation = spentOutputs.popLast();
            } else {
                allocation = new OutputsAllocation(this);
                freshColumnCount++;
            }
            allocation.outputs.setMemoryTracker(tracker);
            bufferCount++;
        }
        take(allocation, KIND_OUTPUTS);
        return allocation.outputs;
    }

    private static long capacityOf(ObjList<? extends Allocation> allocations) {
        long bytes = 0;
        for (int i = 0, n = allocations.size(); i < n; i++) {
            bytes += allocations.getQuick(i).getCapacity();
        }
        return bytes;
    }

    private static @Nullable Throwable freeMemory(Allocation allocation, @Nullable Throwable failure) {
        try {
            allocation.freeMemory();
            return failure;
        } catch (Throwable th) {
            return Misc.foldCleanupFailure(failure, th);
        }
    }

    private void addKind() {
        held.add(0);
        heldPeaks.add(0);
        spentAtOpen.add(0);
    }

    /**
     * Frees the buffers of {@code allocations}, the last first, until it has freed at least {@code targetBytes} or
     * exhausted {@code allocations}, returning the bytes freed (clamped at {@code targetBytes} for remaining math).
     */
    private long freeSpare(ObjList<? extends Allocation> allocations, long targetBytes) {
        long freed = 0;
        while (freed < targetBytes && allocations.size() > 0) {
            final Allocation allocation = allocations.popLast();
            final long capacity = allocation.getCapacity();
            spareBytes -= capacity;
            reclaimedBytes += capacity;
            bufferCount--;
            allocation.freeMemory();
            allocation.keepSpent(this);
            freed = freed > Long.MAX_VALUE - capacity ? Long.MAX_VALUE : freed + capacity;
        }
        return Math.min(freed, targetBytes);
    }

    private boolean isRecycled(Allocation allocation) {
        return allocation.generation == generation;
    }

    /**
     * Returns a released allocation to the pool for its next use, or spends one of an ended execution, see
     * {@link #spend(Allocation, Throwable)}, as release spends those back in the pool when the execution ends. The
     * allocation is no one's but the caller's, so it empties and frees outside the lock, as either may charge the
     * tracker.
     */
    private @Nullable Throwable recycle(Allocation allocation, @Nullable Throwable failure) {
        if (isRecycled(allocation)) {
            try {
                allocation.clear();
            } catch (Throwable th) {
                // a dropped buffer stays held, as no take gets it back
                return freeMemory(allocation, Misc.foldCleanupFailure(failure, th));
            }
            synchronized (this) {
                if (isRecycled(allocation)) {
                    final int kind = allocation.kindOf(this);
                    held.setQuick(kind, held.getQuick(kind) - 1);
                    allocation.returnTo(this);
                    spareBytes += allocation.getCapacity();
                    return failure;
                }
            }
        }
        return spend(allocation, failure);
    }

    private void returnColumn(ColumnAllocation allocation) {
        columns.getQuick(typeIndex(allocation.buffer.getType())).add(allocation);
    }

    /**
     * Frees the memory of the allocation and keeps it for a later execution, see {@link Allocation#keepSpent}, unless
     * the free failed. The free runs outside the pool's lock.
     */
    private @Nullable Throwable spend(Allocation allocation, @Nullable Throwable failure) {
        try {
            allocation.freeMemory();
        } catch (Throwable th) {
            return Misc.foldCleanupFailure(failure, th);
        }
        synchronized (this) {
            allocation.keepSpent(this);
        }
        return failure;
    }

    private @Nullable Throwable spend(ObjList<? extends Allocation> allocations, @Nullable Throwable failure) {
        for (int i = 0, n = allocations.size(); i < n; i++) {
            failure = spend(allocations.getQuick(i), failure);
        }
        allocations.clear();
        return failure;
    }

    private ObjList<? extends Allocation> spentOf(int kind) {
        return switch (kind) {
            case KIND_MAPPING -> spentMappings;
            case KIND_OUTPUTS -> spentOutputs;
            default -> spentColumns.getQuick(kind - KIND_COLUMNS);
        };
    }

    private void take(Allocation allocation, int kind) {
        allocation.generation = generation;
        allocation.tracker = tracker;
        allocation.acquire();
        final int count = held.getQuick(kind) + 1;
        held.setQuick(kind, count);
        heldPeaks.setQuick(kind, Math.max(heldPeaks.getQuick(kind), count));
    }

    /**
     * The index of {@code type} in columnTypes, which the first buffer of the type adds it at.
     */
    private int typeIndex(int type) {
        for (int i = 0, n = columnTypes.size(); i < n; i++) {
            if (columnTypes.getQuick(i) == type) {
                return i;
            }
        }
        columnTypes.add(type);
        columns.add(new ObjList<>());
        spentColumns.add(new ObjList<>());
        addKind();
        return columnTypes.size() - 1;
    }

    /**
     * A buffer of a view that publishes. Its view holds one reference while it may write the buffer; a view that finds
     * the buffer shared leaves it to its readers and takes another from the pool. The last release returns the buffer
     * to the pool, or spends it once the pool's execution has ended.
     */
    abstract static class Allocation extends BufferOwner {
        private final BufferPool pool;
        // the use of the pool the buffer was taken in, and the tracker of that use
        private long generation;
        private @Nullable MemoryTracker tracker;

        private Allocation(BufferPool pool) {
            this.pool = pool;
        }

        /**
         * The bytes of values, offsets or row selections the buffer holds.
         */
        abstract long getWrittenBytes();

        @Override
        protected final @Nullable Throwable free(@Nullable Throwable failure) {
            return pool.recycle(this, failure);
        }

        @Override
        protected @Nullable MemoryTracker getMemoryTracker() {
            return tracker;
        }

        abstract void clear();

        abstract void freeMemory();

        /**
         * The kind of the buffer in its pool's counts, see {@code BufferPool.held}.
         */
        abstract int kindOf(BufferPool pool);

        /**
         * Keeps the buffer, its memory freed, for a later execution of its pool, which sizes it for its own rows, under
         * the pool's lock.
         */
        abstract void keepSpent(BufferPool pool);

        /**
         * Adds the emptied buffer to the free buffers of its pool, under the pool's lock.
         */
        abstract void returnTo(BufferPool pool);
    }

    /**
     * The values of a column of a view that publishes.
     */
    static final class ColumnAllocation extends Allocation {
        final ColumnBuffer buffer;

        private ColumnAllocation(BufferPool pool, ColumnBuffer buffer) {
            super(pool);
            this.buffer = buffer;
            buffer.allocation = this;
        }

        @Override
        public long getCapacity() {
            return buffer.getOwnedCapacity();
        }

        @Override
        long getWrittenBytes() {
            return buffer.getAppendedBytes();
        }

        @Override
        void clear() {
            buffer.clear();
        }

        @Override
        void freeMemory() {
            buffer.close();
        }

        @Override
        void keepSpent(BufferPool pool) {
            pool.spentColumns.getQuick(pool.typeIndex(buffer.getType())).add(this);
        }

        @Override
        int kindOf(BufferPool pool) {
            return KIND_COLUMNS + pool.typeIndex(buffer.getType());
        }

        @Override
        void returnTo(BufferPool pool) {
            pool.returnColumn(this);
        }
    }

    /**
     * The row mapping of a view that publishes.
     */
    static final class MappingAllocation extends Allocation {
        final BatchMapping mapping;

        private MappingAllocation(BufferPool pool, int rows) {
            super(pool);
            mapping = new BatchMapping(rows, this);
        }

        @Override
        public long getCapacity() {
            return mapping.getCapacity() * Integer.BYTES;
        }

        @Override
        long getWrittenBytes() {
            return mapping.size() * Integer.BYTES;
        }

        @Override
        void clear() {
            mapping.clear();
        }

        @Override
        void freeMemory() {
            mapping.close();
        }

        @Override
        void keepSpent(BufferPool pool) {
            pool.spentMappings.add(this);
        }

        @Override
        int kindOf(BufferPool pool) {
            return KIND_MAPPING;
        }

        @Override
        void returnTo(BufferPool pool) {
            pool.mappings.add(this);
        }
    }

    /**
     * The columns that the Rust engine computes for a view that publishes.
     */
    static final class OutputsAllocation extends Allocation {
        final NativeOutputs outputs;

        private OutputsAllocation(BufferPool pool) {
            super(pool);
            outputs = new NativeOutputs(this);
        }

        @Override
        public long getCapacity() {
            return outputs.getCapacity();
        }

        @Override
        long getWrittenBytes() {
            return outputs.getWrittenBytes();
        }

        @Override
        void clear() {
            outputs.clear();
        }

        @Override
        void freeMemory() {
            outputs.close();
        }

        @Override
        void keepSpent(BufferPool pool) {
            pool.spentOutputs.add(this);
        }

        @Override
        int kindOf(BufferPool pool) {
            return KIND_OUTPUTS;
        }

        @Override
        void returnTo(BufferPool pool) {
            pool.outputs.add(this);
        }
    }
}
