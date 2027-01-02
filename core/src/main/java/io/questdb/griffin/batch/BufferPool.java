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
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * The buffers that the views of a driver segment, of a pipeline, or of a reader of its own write and publish, kept for
 * reuse between batches: a published batch holds the buffers it reads, which come back after its last release for any
 * view of the pool to write, so a steady stream of batches allocates nothing. Pooled buffers keep their memory, charged
 * to the execution, until the execution ends, though no more of it than the batches in flight may take, see
 * {@link #hasRoom}: the pool frees the memory of the buffers that come back past it, and of those that come back after
 * the execution ended. A buffer without its memory stays with the pool, and a later batch or execution takes it again,
 * sized for its own rows, so a warm execution makes no buffer of its own. The columns that the Rust engine writes are
 * with the {@link ExecutionMemory} instead, which decides what of them stays for the next execution.
 */
public final class BufferPool {
    // the pooled bytes for each writer and their consumer in a query without a memory limit: more than a batch takes, unless
    // its values are so large that writing them costs more than allocating their buffer
    private static final long UNLIMITED_BATCH_BYTES = 64L << 20;
    // the types of the column buffers, whose shelves follow the others in this order
    private final IntList columnTypes = new IntList();
    private final Shelf mappingShelf = new Shelf();
    private final Shelf rowShelf = new Shelf();
    // every shelf: the mappings, the rows, the values, and the column buffers of each type
    private final ObjList<Shelf> shelves = new ObjList<>();
    // chained sources detached inside release() and released outside this pool monitor
    private final ObjList<BufferOwner> detached = new ObjList<>(0);
    // allocations drained from shelves inside release() and ended outside this pool monitor
    private final ObjList<Allocation> released = new ObjList<>(0);
    private final Shelf valueShelf = new Shelf();
    // the buffers the pool made in this execution
    private int bufferCount;
    // each release ends one; volatile, as a buffer's last holder compares it before it takes the lock
    private volatile long generation;
    // that of the columns the Rust engine writes, or null
    private @Nullable ExecutionMemory memory;
    private @Nullable PlanAnalysis metrics;
    // the capacity of the pooled buffers
    private long spareBytes;
    private @Nullable MemoryTracker tracker;
    // the drivers that write batches to the buffers of the pool at once
    private int writerCount;

    public BufferPool() {
        shelves.add(mappingShelf);
        shelves.add(rowShelf);
        shelves.add(valueShelf);
    }

    /**
     * Opens the pool for an execution under {@code context}.
     */
    public void open(SqlExecutionContext context) {
        open(context.getMemoryTracker(), ExecutionMemory.of(context), null);
    }

    /**
     * Opens the pool for an execution under {@code context} and records buffer metrics to {@code metrics}, if any.
     */
    void open(SqlExecutionContext context, @Nullable PlanAnalysis metrics) {
        open(context.getMemoryTracker(), ExecutionMemory.of(context), metrics);
    }

    /**
     * Opens the pool for buffers that {@code tracker} pays for.
     */
    public void open(@Nullable MemoryTracker tracker) {
        open(tracker, null, null);
    }

    @TestOnly
    public static boolean localCacheAcceptsMappingForTesting(BufferPool pool, int rows) {
        final LocalCache cache = new LocalCache();
        cache.open(null);
        final BatchMapping mapping = pool.takeMapping(rows);
        mapping.setCapacity(rows);
        CairoException.rethrowCleanupFailure(cache.releaseMapping(mapping.allocation, null));
        final BatchMapping cached = cache.takeMapping();
        if (cached != null) {
            CairoException.rethrowCleanupFailure(cached.allocation.release(null));
            return true;
        }
        CairoException.rethrowCleanupFailure(cache.flush(null));
        return false;
    }

    @TestOnly
    public static boolean localCacheAcceptsOutputsForTesting(NativeOutputs outputs) {
        final LocalCache cache = new LocalCache();
        cache.open(null);
        CairoException.rethrowCleanupFailure(cache.releaseOutputs(outputs.allocation, null));
        final NativeOutputs cached = cache.takeOutputs(outputs.getKind());
        if (cached != null) {
            CairoException.rethrowCleanupFailure(cached.allocation.release(null));
            return true;
        }
        CairoException.rethrowCleanupFailure(cache.flush(null));
        return false;
    }

    @TestOnly
    public synchronized int getBufferCountForTesting() {
        return bufferCount;
    }

    @TestOnly
    public synchronized int getHeldOutputsCountForTesting(NativeOutputs.Kind kind) {
        return (kind == NativeOutputs.Kind.ROWS ? rowShelf : valueShelf).held;
    }

    @TestOnly
    public void openForTesting(@Nullable MemoryTracker tracker, @Nullable PlanAnalysis metrics) {
        open(tracker, null, metrics);
    }

    /**
     * Frees the pooled buffers and ends the execution's use of the pool. The next execution takes the spent buffers,
     * which it sizes for the rows of its own batches. Native outputs stay under {@link ExecutionMemory}, which bounds
     * total idle bytes across all drivers.
     */
    public @Nullable Throwable release(@Nullable Throwable failure) {
        synchronized (this) {
            generation++;
            tracker = null;
            memory = null;
            metrics = null;
            if (bufferCount == 0) {
                // no buffer of this execution exists, as at the close after the execution ended
                return failure;
            }
            for (int i = 0, n = shelves.size(); i < n; i++) {
                final ObjList<Allocation> free = shelves.getQuick(i).free;
                for (int j = 0, m = free.size(); j < m; j++) {
                    final Allocation allocation = free.getQuick(j);
                    final BufferOwner source = allocation.detachSource();
                    if (source != null) {
                        detached.add(source);
                    }
                    released.add(allocation);
                }
                free.clear();
            }
            bufferCount = 0;
            spareBytes = 0;
        }
        // End freed allocations outside this pool monitor so FFI teardown and ExecutionMemory
        // interactions never nest inside BufferPool's monitor.
        for (int i = 0, n = released.size(); i < n; i++) {
            final Allocation allocation = released.getQuick(i);
            try {
                allocation.end();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
                released.setQuick(i, null);
            }
        }
        synchronized (this) {
            for (int i = 0, n = released.size(); i < n; i++) {
                final Allocation allocation = released.getQuick(i);
                if (allocation != null) {
                    allocation.shelf.spent.add(allocation);
                }
            }
            released.clear();
        }
        for (int i = detached.size() - 1; i >= 0; i--) {
            failure = releaseDetached(detached.getQuick(i), failure);
        }
        detached.clear();
        return failure;
    }

    /**
     * {@code writerCount}: the writers of batches to the buffers of the open pool, one unless its user sets more.
     */
    synchronized void setWriterCount(int writerCount) {
        this.writerCount = writerCount;
    }

    ColumnBuffer takeColumn(int type, int rows) {
        final Shelf shelf;
        ColumnAllocation allocation;
        final MemoryTracker openTracker;
        final long openGeneration;
        final boolean isSpent;
        synchronized (this) {
            shelf = columnsOf(type);
            openTracker = tracker;
            openGeneration = generation;
            allocation = (ColumnAllocation) takeFree(shelf);
            if (allocation != null) {
                // the pool keeps no buffer's memory past the execution that took it, see release
                assert allocation.buffer.getMemoryTracker() == openTracker;
                lend(allocation);
                return allocation.buffer;
            }
            allocation = (ColumnAllocation) shelf.takeSpent();
            if (allocation != null) {
                isSpent = true;
                bufferCount++;
                lend(allocation);
            } else {
                isSpent = false;
            }
        }
        if (isSpent) {
            // size the spent buffer outside the pool monitor so sibling drivers do not contend during allocation
            try {
                allocation.buffer.reopen(openTracker, rows);
            } catch (Throwable th) {
                allocation.markFailedReopen();
                allocation.release(th);
                throw th;
            }
            if (generation != openGeneration) {
                final CairoException closed = CairoException.nonCritical().put("buffer pool closed while allocating column buffer");
                CairoException.rethrowCleanupFailure(allocation.release(closed));
                throw closed;
            }
            return allocation.buffer;
        }
        final ColumnBuffer fresh = new ColumnBuffer(type, openTracker, rows);
        synchronized (this) {
            if (generation != openGeneration) {
                // pool ended while allocating outside the monitor
                fresh.close();
                throw CairoException.nonCritical().put("buffer pool closed while allocating column buffer");
            }
            allocation = new ColumnAllocation(this, shelf, fresh);
            if (metrics != null) {
                metrics.addMetric(PlanAnalysis.Metric.FRESH_COLUMNS, 1);
            }
            bufferCount++;
            lend(allocation);
            return allocation.buffer;
        }
    }

    BatchMapping takeMapping(int rows) {
        MappingAllocation allocation;
        final long openGeneration;
        final boolean isSpent;
        synchronized (this) {
            openGeneration = generation;
            allocation = (MappingAllocation) takeFree(mappingShelf);
            isSpent = allocation == null && mappingShelf.spent.size() > 0;
            if (allocation == null) {
                if (isSpent) {
                    allocation = (MappingAllocation) mappingShelf.takeSpent();
                } else {
                    allocation = new MappingAllocation(this, mappingShelf, rows);
                    if (metrics != null) {
                        metrics.addMetric(PlanAnalysis.Metric.FRESH_MAPPINGS, 1);
                    }
                }
                // the mapping holds no memory yet, which the tracker would charge
                allocation.mapping.setMemoryTracker(tracker);
                bufferCount++;
            }
            lend(allocation);
        }
        if (isSpent) {
            // the caller's alone, it sizes for its rows outside the lock
            try {
                allocation.mapping.setCapacity(rows);
            } catch (Throwable th) {
                allocation.markFailedReopen();
                allocation.release(th);
                throw th;
            }
            if (generation != openGeneration) {
                final CairoException closed = CairoException.nonCritical().put("buffer pool closed while allocating mapping");
                CairoException.rethrowCleanupFailure(allocation.release(closed));
                throw closed;
            }
        }
        return allocation.mapping;
    }

    /**
     * Takes memory for the columns that the Rust engine writes for one view.
     */
    public NativeOutputs takeOutputs(NativeOutputs.Kind kind) {
        final OutputsAllocation allocation;
        final ExecutionMemory openMemory;
        final MemoryTracker openTracker;
        final long openGeneration;
        final boolean needsOpen;
        synchronized (this) {
            openGeneration = generation;
            final Shelf shelf = kind == NativeOutputs.Kind.ROWS ? rowShelf : valueShelf;
            OutputsAllocation taken = (OutputsAllocation) takeFree(shelf);
            if (taken == null) {
                taken = takeSpentOutputs(shelf);
                if (taken == null) {
                    taken = new OutputsAllocation(this, shelf, kind);
                    if (metrics != null) {
                        metrics.addMetric(PlanAnalysis.Metric.FRESH_COLUMNS, 1);
                    }
                }
                openMemory = memory;
                openTracker = tracker;
                needsOpen = true;
                bufferCount++;
            } else {
                openMemory = null;
                openTracker = null;
                needsOpen = false;
            }
            lend(taken);
            allocation = taken;
        }
        if (needsOpen) {
            // Open outside this pool monitor so destroying a previous ExecutionMemory's native
            // object never nests inside BufferPool's monitor.
            try {
                allocation.outputs.open(openMemory, openTracker);
            } catch (Throwable th) {
                allocation.markFailedReopen();
                allocation.release(th);
                throw th;
            }
            if (generation != openGeneration) {
                final CairoException closed = CairoException.nonCritical().put("buffer pool closed while allocating native outputs");
                CairoException.rethrowCleanupFailure(allocation.release(closed));
                throw closed;
            }
        }
        return allocation.outputs;
    }

    /**
     * Takes a spent outputs entry from {@code shelf}, preferring one whose native object survived
     * {@link ExecutionMemory#end} over one that {@link ExecutionMemory#end} destroyed to fit the idle byte budget.
     * Caller holds this pool's monitor.
     */
    private static @Nullable OutputsAllocation takeSpentOutputs(Shelf shelf) {
        final ObjList<Allocation> spent = shelf.spent;
        final int n = spent.size();
        if (n == 0) {
            return null;
        }
        for (int i = n - 1; i >= 0; i--) {
            final OutputsAllocation candidate = (OutputsAllocation) spent.getQuick(i);
            if (candidate.outputs.getAddressIfCreated() != 0) {
                spent.remove(i);
                return candidate;
            }
        }
        return (OutputsAllocation) spent.popLast();
    }

    private Shelf columnsOf(int type) {
        final int first = shelves.size() - columnTypes.size();
        for (int i = 0, n = columnTypes.size(); i < n; i++) {
            if (columnTypes.getQuick(i) == type) {
                return shelves.getQuick(first + i);
            }
        }
        columnTypes.add(type);
        final Shelf shelf = new Shelf();
        shelves.add(shelf);
        return shelf;
    }

    /**
     * Whether the pool may keep {@code bytes} more: the pooled buffers take no more than the batches in flight may, and
     * less where the query is short of memory, see {@link QueryBudget#canPoolBatches}.
     */
    private boolean hasRoom(long bytes) {
        return tracker != null && tracker.hasLimit()
                ? tracker.getBudget().canPoolBatches(spareBytes + bytes, writerCount)
                : spareBytes + bytes <= (writerCount + 1) * UNLIMITED_BATCH_BYTES;
    }

    private boolean isRecycled(Allocation allocation) {
        return allocation.generation == generation;
    }

    private void lend(Allocation allocation) {
        allocation.generation = generation;
        allocation.tracker = tracker;
        allocation.acquire();
        if (metrics != null) {
            final Shelf shelf = allocation.shelf;
            shelf.held++;
            if (shelf.held > shelf.heldPeak) {
                shelf.heldPeak = shelf.held;
                if (shelf.heldPeak > shelf.spentAtOpen) {
                    metrics.addMetric(PlanAnalysis.Metric.HELD_PEAK_EXCESS, 1);
                }
            }
            metrics.addMetric(PlanAnalysis.Metric.HELD_BUFFERS, 1);
        }
    }

    private synchronized void open(@Nullable MemoryTracker tracker, @Nullable ExecutionMemory memory, @Nullable PlanAnalysis metrics) {
        this.tracker = tracker;
        this.memory = memory;
        this.metrics = metrics;
        writerCount = 1;
        if (metrics != null) {
            int spent = 0;
            for (int i = 0, n = shelves.size(); i < n; i++) {
                spent += shelves.getQuick(i).open();
            }
            if (spent > 0) {
                metrics.addMetric(PlanAnalysis.Metric.SPENT_BUFFERS, spent);
            }
        }
    }

    /**
     * Returns a released allocation to the pool for its next use, or spends one that the pool has no room for, see
     * {@link #hasRoom}, or that comes back after its use of the pool ended. The allocation belongs exclusively to the
     * caller, so it clears and frees its memory outside this pool's monitor, detaching from any
     * {@link ExecutionMemory} or {@link ExecutionMemory.PinnedMemory} before re-entering the spent shelf.
     */
    private @Nullable Throwable recycle(Allocation allocation, @Nullable Throwable failure) {
        boolean isDropped = false;
        if (isRecycled(allocation)) {
            try {
                allocation.clear();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
                isDropped = true;
            }
        }
        BufferOwner detachedSource = null;
        boolean isOverRoom = false;
        boolean isEnded = false;
        synchronized (this) {
            if (isRecycled(allocation)) {
                if (isDropped) {
                    if (metrics != null) {
                        allocation.shelf.held--;
                        metrics.addMetric(PlanAnalysis.Metric.HELD_BUFFERS, -1);
                    }
                    bufferCount--;
                    detachedSource = allocation.detachSource();
                } else {
                    final long capacity = allocation.getCapacity();
                    if (!hasRoom(capacity)) {
                        if (metrics != null) {
                            allocation.shelf.held--;
                            metrics.addMetric(PlanAnalysis.Metric.HELD_BUFFERS, -1);
                        }
                        bufferCount--;
                        detachedSource = allocation.detachSource();
                        isOverRoom = true;
                    } else {
                        if (metrics != null) {
                            allocation.shelf.held--;
                            metrics.addMetric(PlanAnalysis.Metric.HELD_BUFFERS, -1);
                            metrics.addMetric(PlanAnalysis.Metric.POOLED_BUFFER_BYTES, capacity);
                        }
                        allocation.shelf.free.add(allocation);
                        spareBytes += capacity;
                        return failure;
                    }
                }
            } else {
                isEnded = true;
            }
        }
        if (isDropped) {
            try {
                allocation.freeMemory();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            return detachedSource != null ? releaseDetached(detachedSource, failure) : failure;
        }
        if (isOverRoom) {
            try {
                allocation.freeMemory();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
                return detachedSource != null ? releaseDetached(detachedSource, failure) : failure;
            }
            synchronized (this) {
                allocation.shelf.spent.add(allocation);
            }
            return detachedSource != null ? releaseDetached(detachedSource, failure) : failure;
        }
        if (detachedSource != null) {
            failure = releaseDetached(detachedSource, failure);
        }
        return isEnded ? spend(allocation, true, failure) : failure;
    }

    private static @Nullable Throwable releaseDetached(BufferOwner source, @Nullable Throwable failure) {
        try {
            return source.release(failure);
        } catch (Throwable th) {
            return Misc.foldCleanupFailure(failure, th);
        }
    }

    /**
     * Frees the memory of the allocation outside this pool's monitor, or ends its use where that {@code isOver}, and
     * keeps it for a later use, see {@link Shelf}, unless the free failed.
     */
    private @Nullable Throwable spend(Allocation allocation, boolean isOver, @Nullable Throwable failure) {
        final BufferOwner detachedSource = allocation.detachSource();
        try {
            if (isOver) {
                allocation.endLate();
            } else {
                allocation.freeMemory();
            }
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
            return detachedSource != null ? releaseDetached(detachedSource, failure) : failure;
        }
        synchronized (this) {
            if (isRecycled(allocation)) {
                if (metrics != null) {
                    allocation.shelf.held--;
                    metrics.addMetric(PlanAnalysis.Metric.HELD_BUFFERS, -1);
                }
                bufferCount--;
            }
            allocation.shelf.spent.add(allocation);
        }
        return detachedSource != null ? releaseDetached(detachedSource, failure) : failure;
    }

    private @Nullable Allocation takeFree(Shelf shelf) {
        if (shelf.free.size() == 0) {
            return null;
        }
        final Allocation allocation = shelf.free.popLast();
        final long capacity = allocation.getCapacity();
        spareBytes -= capacity;
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.POOLED_BUFFER_BYTES, -capacity);
        }
        return allocation;
    }

    /**
     * A buffer of a view that publishes. Its view holds one reference while it may write the buffer; a view that finds
     * the buffer shared leaves it to its readers and takes another from the pool. The last release returns the buffer
     * to the pool, see {@link #recycle}.
     */
    abstract static class Allocation extends BufferOwner {
        final Shelf shelf;
        private final BufferPool pool;
        // the use of the pool the buffer was taken in, and the tracker of that use
        private long generation;
        // set when reopen/resize outside the monitor failed, so free() returns to shelf.spent instead of shelf.free
        private boolean isFailedReopen;
        private @Nullable MemoryTracker tracker;

        private Allocation(BufferPool pool, Shelf shelf) {
            this.pool = pool;
            this.shelf = shelf;
        }

        @Override
        public final @Nullable Throwable free(@Nullable Throwable failure) {
            if (isFailedReopen) {
                isFailedReopen = false;
                return pool.spend(this, false, failure);
            }
            return pool.recycle(this, failure);
        }

        void markFailedReopen() {
            isFailedReopen = true;
        }

        @Override
        public @Nullable MemoryTracker getMemoryTracker() {
            return tracker;
        }

        abstract void clear();

        @Nullable BufferOwner detachSource() {
            return null;
        }

        /**
         * Ends the use of the pool that the allocation was taken in, which frees its memory.
         */
        void end() {
            freeMemory();
        }

        /**
         * Ends an allocation returned after its pool generation already closed, detaching from any execution memory
         * before the shell re-enters {@link Shelf#spent}.
         */
        void endLate() {
            end();
        }

        abstract void freeMemory();
    }

    /**
     * The values of a column of a view that publishes.
     */
    public static final class ColumnAllocation extends Allocation {
        final ColumnBuffer buffer;

        private ColumnAllocation(BufferPool pool, Shelf shelf, ColumnBuffer buffer) {
            super(pool, shelf);
            this.buffer = buffer;
            buffer.allocation = this;
        }

        @Override
        public long getCapacity() {
            return buffer.getOwnedCapacity();
        }

        @Override
        void clear() {
            buffer.clear();
        }

        @Override
        void freeMemory() {
            buffer.close();
        }
    }

    /**
     * The row mapping of a view that publishes.
     */
    public static final class MappingAllocation extends Allocation {
        final BatchMapping mapping;

        private MappingAllocation(BufferPool pool, Shelf shelf, int rows) {
            super(pool, shelf);
            mapping = new BatchMapping(rows, this);
        }

        @Override
        public long getCapacity() {
            return (long) mapping.getCapacity() * Integer.BYTES;
        }

        @Override
        void clear() {
            mapping.clear();
        }

        @Override
        void freeMemory() {
            mapping.close();
        }
    }

    /**
     * The columns that the Rust engine writes for a view that publishes.
     */
    public static final class OutputsAllocation extends Allocation {
        public final NativeOutputs outputs;
        private boolean isSourceHeld;
        private @Nullable BufferOwner source;

        private OutputsAllocation(BufferPool pool, Shelf shelf, NativeOutputs.Kind kind) {
            super(pool, shelf);
            outputs = new NativeOutputs(kind, this);
        }

        @Override
        public long getCapacity() {
            return outputs.getCapacity();
        }

        @Override
        protected void onPin() {
            final BufferOwner pinnedSource;
            synchronized (this) {
                pinnedSource = source;
            }
            if (pinnedSource != null) {
                pinnedSource.onPin();
            }
        }

        @Override
        protected void onUnpin() {
            final BufferOwner pinnedSource;
            synchronized (this) {
                pinnedSource = source;
            }
            if (pinnedSource != null) {
                pinnedSource.onUnpin();
            }
        }

        // any reader may call it
        @Override
        protected synchronized void onRetain() {
            if (source != null && !isSourceHeld) {
                source.retain();
                isSourceHeld = true;
            }
        }

        @Override
        void clear() {
            try {
                setSource(null);
            } finally {
                outputs.clearHeld();
            }
        }

        // the memory may stay for the next execution, see NativeOutputs#release
        @Override
        void end() {
            try {
                setSource(null);
            } finally {
                outputs.release();
            }
        }

        @Override
        void endLate() {
            try {
                setSource(null);
            } finally {
                outputs.releaseDetached();
            }
        }

        @Override
        @Nullable BufferOwner detachSource() {
            synchronized (this) {
                final BufferOwner released = isSourceHeld ? this.source : null;
                isSourceHeld = false;
                this.source = null;
                return released;
            }
        }

        @Override
        void freeMemory() {
            try {
                setSource(null);
            } finally {
                outputs.releaseDetached();
            }
        }

        // see NativeOutputs#setSource
        void setSource(@Nullable BufferOwner source) {
            final BufferOwner released;
            synchronized (this) {
                released = isSourceHeld && this.source != source ? this.source : null;
                isSourceHeld &= released == null;
                this.source = source;
            }
            if (released != null) {
                CairoException.rethrowCleanupFailure(released.release(null));
            }
        }
    }

    /**
     * Per-driver thread-local cache of unshared allocations recycled between batches within a morsel, avoiding shared
     * {@link BufferPool} monitor acquisitions when queries run without a memory limit. Flushed on morsel leave and release.
     */
    static final class LocalCache {
        private static final int MAX_COLUMNS = 16;
        // cap locally cached column buffers so oversized variable-width buffers return to BufferPool's room check
        private static final long MAX_CACHED_COLUMN_BYTES = 1L << 20;
        private static final int MAX_MAPPINGS = 4;
        private static final int MAX_OUTPUTS = 2;
        private final ObjList<ColumnAllocation> columns = new ObjList<>(0);
        private final ObjList<MappingAllocation> mappings = new ObjList<>(0);
        private final ObjList<OutputsAllocation> rowOutputs = new ObjList<>(0);
        private final ObjList<OutputsAllocation> valueOutputs = new ObjList<>(0);
        private boolean isEnabled;

        @Nullable Throwable flush(@Nullable Throwable failure) {
            failure = flushList(columns, failure);
            failure = flushList(mappings, failure);
            failure = flushList(rowOutputs, failure);
            return flushList(valueOutputs, failure);
        }

        public void open(@Nullable MemoryTracker tracker) {
            isEnabled = tracker == null || !tracker.hasLimit();
        }

        @Nullable Throwable releaseColumn(ColumnAllocation allocation, @Nullable Throwable failure) {
            if (isEnabled && columns.size() < MAX_COLUMNS && !allocation.isShared()
                    && allocation.getCapacity() <= MAX_CACHED_COLUMN_BYTES) {
                try {
                    allocation.clear();
                    columns.add(allocation);
                    return failure;
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                    return allocation.release(failure);
                }
            }
            return allocation.release(failure);
        }

        @Nullable Throwable releaseMapping(MappingAllocation allocation, @Nullable Throwable failure) {
            if (isEnabled && mappings.size() < MAX_MAPPINGS && !allocation.isShared()
                    && allocation.getCapacity() <= MAX_CACHED_COLUMN_BYTES) {
                try {
                    allocation.clear();
                    mappings.add(allocation);
                    return failure;
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                    return allocation.release(failure);
                }
            }
            return allocation.release(failure);
        }

        @Nullable Throwable releaseOutputs(OutputsAllocation allocation, @Nullable Throwable failure) {
            if (isEnabled && !allocation.isShared() && allocation.getCapacity() <= MAX_CACHED_COLUMN_BYTES) {
                final ObjList<OutputsAllocation> list = allocation.outputs.getKind() == NativeOutputs.Kind.ROWS ? rowOutputs : valueOutputs;
                if (list.size() < MAX_OUTPUTS) {
                    try {
                        allocation.clear();
                        list.add(allocation);
                        return failure;
                    } catch (Throwable th) {
                        failure = Misc.foldCleanupFailure(failure, th);
                        return allocation.release(failure);
                    }
                }
            }
            return allocation.release(failure);
        }

        @Nullable ColumnBuffer takeColumn(int type) {
            for (int i = columns.size() - 1; i >= 0; i--) {
                final ColumnAllocation allocation = columns.getQuick(i);
                if (allocation.buffer.getType() == type) {
                    columns.remove(i);
                    return allocation.buffer;
                }
            }
            return null;
        }

        @Nullable BatchMapping takeMapping() {
            return mappings.size() > 0 ? mappings.popLast().mapping : null;
        }

        public @Nullable NativeOutputs takeOutputs(NativeOutputs.Kind kind) {
            final ObjList<OutputsAllocation> list = kind == NativeOutputs.Kind.ROWS ? rowOutputs : valueOutputs;
            return list.size() > 0 ? list.popLast().outputs : null;
        }

        private static @Nullable Throwable flushList(ObjList<? extends Allocation> list, @Nullable Throwable failure) {
            for (int i = list.size() - 1; i >= 0; i--) {
                final Allocation allocation = list.getQuick(i);
                try {
                    failure = allocation.release(failure);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            list.clear();
            return failure;
        }
    }

    /**
     * The buffers of one kind, any of which stands for any other.
     */
    private static final class Shelf {
        // the buffers back in the pool, which keep their memory
        private final ObjList<Allocation> free = new ObjList<>(0);
        // the buffers whose memory the pool freed, which the next batch to take one sizes for its rows, before the pool
        // makes any
        private final ObjList<Allocation> spent = new ObjList<>(0);
        // the buffers of this execution that views and batches hold, and the most they held at once
        private int held;
        private int heldPeak;
        // the spent buffers when the execution opened
        private int spentAtOpen;

        private int open() {
            held = 0;
            heldPeak = 0;
            spentAtOpen = spent.size();
            return spentAtOpen;
        }

        private @Nullable Allocation takeSpent() {
            return spent.size() > 0 ? spent.popLast() : null;
        }
    }
}
